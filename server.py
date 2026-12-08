
"""SAP SuccessFactors MCP Server - Use Case 2.

Organizational structuring and job descriptions, with AI analysis.

Tools:
  Org structure
  - get_org_units        companies, business units, divisions, departments,
                         locations, job codes
  - analyze_positions    span of control, layers, vacancies, data quality
  - get_positions        search / get (with incumbent) / vacant / children
  - get_org_chart        position subtree with spans, for restructure work
  Job architecture and job descriptions
  - get_job_architecture families, roles, role-to-job-code mappings, skills
  - get_job_profile      search / get full job description (readable
                         competencies IDs, skills, education, interview Qs)
  - review_job_profiles  completeness check across many profiles
  Write-back (disabled unless ENABLE_WRITES=true; dry run by default)
  - update_job_profile_description

Authentication: SAP_API_KEY environment variable -> HTTP APIKey header.
MCP endpoint: /mcp    Health endpoint: /health
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote

import httpx
import uvicorn
from dotenv import load_dotenv
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from starlette.requests import Request
from starlette.responses import JSONResponse

load_dotenv()

# ============================================================
# CONFIGURATION
# ============================================================

# One OData v2 service serves Foundation Objects, Position Management,
# Employee Central and Job Profile Builder. SAP_EC_BASE_URL wins if set,
# otherwise SAP_BASE_URL (as in the original .env) is used.
BASE_URL = (
    os.getenv("SAP_EC_BASE_URL")
    or os.getenv("SAP_BASE_URL")
    or "https://sandbox.api.sap.com/successfactors/odata/v2"
).strip()

PORT = int(os.getenv("PORT", "8000"))
DEFAULT_TOP = 25
MAX_TOP = 100

MAX_CHARS = int(os.getenv("MAX_RESPONSE_CHARS", "60000"))
HTTP_TIMEOUT = float(os.getenv("SF_TIMEOUT_SECONDS", "30"))

# Write-back to SuccessFactors. Off by default; even when on, every write
# tool defaults to dry_run=True and only sends when dry_run=False.
ENABLE_WRITES = (
    os.getenv("ENABLE_WRITES", "false").lower() == "true"
)

_MS_DATE = re.compile(r"^/Date\((-?\d+)([+-]\d+)?\)/$")
_DATE_ONLY = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_client: httpx.AsyncClient | None = None

# ============================================================
# MCP INITIALIZATION
# ============================================================

mcp = FastMCP(
    name="SAP SuccessFactors MCP - Org Design & Job Descriptions",
    instructions=(
        "SAP SuccessFactors tools for organizational structuring and job "
        "descriptions. Use analyze_positions for org-wide metrics, "
        "get_org_chart and get_positions to drill into a part of the "
        "organization, get_org_units for the org hierarchy and job codes, "
        "and get_job_architecture, get_job_profile and review_job_profiles "
        "for job descriptions. Always cite position codes, department codes "
        "and job profile codes. Never invent numbers. "
        "update_job_profile_description changes data in SuccessFactors: "
        "always show the dry-run preview and get explicit human approval "
        "before calling it with dry_run=False."
    ),
)

# ============================================================
# HTTP CLIENTS
# ============================================================

def _get_api_key() -> str:
    # Strip whitespace/CR so keys pasted with spaces or Windows line
    # endings do not produce illegal HTTP header values.
    api_key = (os.getenv("SAP_API_KEY") or "").strip()

    if not api_key:
        raise ToolError(
            "SAP_API_KEY environment variable is not configured."
        )

    return api_key


def _get_client() -> httpx.AsyncClient:
    global _client

    if _client is None:
        _client = httpx.AsyncClient(
            headers={
                "APIKey": _get_api_key(),
                "Accept": "application/json",
            },
            timeout=HTTP_TIMEOUT,
        )

    return _client


async def _request(
    client: httpx.AsyncClient,
    base_url: str,
    entity: str,
    params: dict[str, Any] | None = None,
    json_body: Any = None,
) -> dict:

    safe = "'(),/:"

    query = "&".join(
        f"{key}={quote(str(value), safe=safe)}"
        for key, value in (params or {}).items()
        if value is not None
    )

    url = f"{base_url.rstrip('/')}/{entity.lstrip('/')}"

    if query:
        url += f"?{query}"

    response = None

    attempts = 4

    for attempt in range(attempts):

        try:
            if json_body is None:
                response = await client.get(url)
            else:
                response = await client.post(url, json=json_body)

        except httpx.TimeoutException:
            if attempt == attempts - 1:
                raise ToolError(
                    "Request to SAP SuccessFactors timed out."
                )

            await asyncio.sleep(1.5 * (attempt + 1))
            continue

        except httpx.HTTPError as exc:
            raise ToolError(
                f"Network error calling SAP: {exc}"
            )

        # SAP API Business Hub returns rate-limit faults as HTTP 500
        # with "Rate limit" in the body, not as 429.
        rate_limited = (
            response.status_code == 500
            and "Rate limit" in response.text
        )

        if response.status_code in (429, 502, 503, 504) or rate_limited:
            if attempt < attempts - 1:
                # Sandbox quota windows are ~1 minute: back off 10s, 20s, 30s.
                await asyncio.sleep(10 * (attempt + 1) if rate_limited else 1.5 * (attempt + 1))
                continue

        break

    assert response is not None

    if response.status_code >= 400:

        detail = response.text[:500]

        try:
            error = response.json().get("error", {})
            message = error.get("message", {})
            detail = (
                message.get("value", detail)
                if isinstance(message, dict)
                else str(message)
            )
        except Exception:
            pass

        # Never echo the API key back to the model/client
        # (SAP rate-limit faults include it as "Identifier").
        api_key = (os.getenv("SAP_API_KEY") or "").strip()
        if api_key:
            detail = detail.replace(api_key, "***")

        hints = {
            400: "Check OData field names, filters, and parameters.",
            401: "Check SAP_API_KEY.",
            403: "API key or sandbox permissions do not allow this entity.",
            404: "Entity or record not found.",
            500: "SAP server error or sandbox rate limit; retry shortly.",
        }

        raise ToolError(
            f"SuccessFactors error {response.status_code}. "
            f"{hints.get(response.status_code, '')} {detail}"
        )

    try:
        return response.json()
    except ValueError:
        raise ToolError("SAP returned an invalid JSON response.")


# ============================================================
# DATA SCOPE: THE 20 USE CASE 2 TABLES
# ============================================================
# Usable record counts verified in the SAP sandbox on 2026-12-07
# (rerun count_uc2_records.py to refresh).
#
#   Table (OData entity)        Records  Read as
#   Position                    1,626    entity set (active; 577 vacant)
#   EmpJob                      1,487    entity set (position holders)
#   FOCompany                      47    entity set
#   FOBusinessUnit                 90    entity set
#   FODivision                     36    entity set
#   FODepartment                  631    entity set
#   FOLocation                    123    entity set
#   FOJobCode                     650    entity set
#   FamilyEntity                    9    entity set
#   RoleEntity                     24    entity set
#   JobCodeMappingEntity           19    $expand RoleEntity/jobCodeMappings
#   JobProfile                    700    entity set
#   JobProfileLocalizedData     1,360    $expand JobProfile/longDesciptions,
#                                        shortDesciptions; upsert (write-back)
#   CompetencyContent           2,582    $expand JobProfile/competencyContents
#   EducationDegreeContent        596    $expand JobProfile/educationDegreeContents
#   InterviewQuestionContent      864    $expand JobProfile/interviewQuestionContents
#   SkillContent                   57    $expand JobProfile/skillContents
#   SkillEntity                   126    entity set
#   EducationDegreeEntity           9    entity set
#   InterviewQuestionEntity         8    entity set
#
# Not used: CompetencyEntity (errors in the sandbox), JobResponsibilityContent
# (0 records), PositionRequisitionStatus and PerGlobalInfoARE (not usable).

ENTITIES = {
    "org_structure": {
        "Position",
        "EmpJob",
        "FOCompany",
        "FOBusinessUnit",
        "FODivision",
        "FODepartment",
        "FOLocation",
        "FOJobCode",
    },
    "job_architecture": {
        "FamilyEntity",
        "RoleEntity",
        "JobProfile",
        "JobProfileLocalizedData",
        "SkillEntity",
        "EducationDegreeEntity",
        "InterviewQuestionEntity",
    },
}

# Navigations allowed in $expand, each mapped to the table it reads.
ALLOWED_EXPANDS = {
    "parentPosition": "Position",
    "cust_toBusinessUnit": "FOBusinessUnit",
    "cust_toDivision": "FODivision",
    "jobCodeMappings": "JobCodeMappingEntity",
    "roleNav": "RoleEntity",
    "longDesciptions": "JobProfileLocalizedData",
    "shortDesciptions": "JobProfileLocalizedData",
    "competencyContents": "CompetencyContent",
    "educationDegreeContents": "EducationDegreeContent",
    "interviewQuestionContents": "InterviewQuestionContent",
    "skillContents": "SkillContent",
}

ALLOWED_ENTITIES = set().union(*ENTITIES.values())



# EMPLOYEE CENTRAL HELPER FUNCTIONS
# ============================================================

def _quote(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _date_literal(value: str) -> str:

    value = value.strip()

    if _DATE_ONLY.fullmatch(value):
        return f"datetime'{value}T00:00:00'"

    if re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}",
        value
    ):
        return f"datetime'{value}'"

    raise ToolError(
        f"Invalid date '{value}'. Use YYYY-MM-DD."
    )


def _and(*parts: str | None) -> str | None:

    valid = [part for part in parts if part]

    return " and ".join(
        f"({part})" if " or " in part else part
        for part in valid
    ) or None


def _clean(obj: Any) -> Any:

    if isinstance(obj, dict):

        if set(obj) == {"results"}:
            return _clean(obj["results"])

        result = {}

        for key, value in obj.items():

            if key == "__metadata" or value is None:
                continue

            if isinstance(value, dict) and "__deferred" in value:
                continue

            result[key] = _clean(value)

        return result

    if isinstance(obj, list):
        return [_clean(item) for item in obj]

    if isinstance(obj, str):

        match = _MS_DATE.match(obj)

        if match:
            try:
                return datetime.fromtimestamp(
                    int(match.group(1)) / 1000,
                    tz=timezone.utc
                ).strftime("%Y-%m-%d")

            except (OverflowError, OSError, ValueError):
                return obj

    return obj


def _finalize(data: Any) -> Any:

    serialized = json.dumps(
        data,
        ensure_ascii=False,
        default=str
    )

    if len(serialized) <= MAX_CHARS:
        return data

    return {
        "truncated": True,
        "note": (
            f"Response was {len(serialized)} characters; "
            f"limit is {MAX_CHARS}. Narrow the date range "
            "or lower the top parameter."
        ),
        "preview": serialized[:MAX_CHARS],
    }


async def _query(
    entity: str,
    *,
    filter: str | None = None,
    select: str | None = None,
    expand: str | None = None,
    orderby: str | None = None,
    top: int = DEFAULT_TOP,
    skip: int = 0,
    extra: dict[str, Any] | None = None,
    max_top: int = MAX_TOP,
) -> tuple[list, bool]:
    """Run one OData query; return (cleaned rows, has_more). No truncation."""

    if entity not in ALLOWED_ENTITIES:
        raise ToolError(
            f"Entity '{entity}' is not enabled on this server."
        )

    if expand:
        blocked = [
            nav for nav in (part.strip() for part in expand.split(","))
            if nav and nav.split("/")[0] not in ALLOWED_EXPANDS
        ]
        if blocked:
            raise ToolError(f"Expand {blocked} is not enabled on this server.")

    top = max(1, min(int(top), max_top))

    params: dict[str, Any] = {
        "$format": "json",
        "$top": top,
    }

    if skip:
        params["$skip"] = max(0, int(skip))

    if filter:
        params["$filter"] = filter

    if select:
        params["$select"] = select

    if expand:
        params["$expand"] = expand

    if orderby:
        params["$orderby"] = orderby

    if extra:
        params.update(extra)

    data = await _request(
        _get_client(),
        BASE_URL,
        entity,
        params
    )

    data = data.get("d", {})

    rows = data.get(
        "results",
        [data] if data else []
    )

    has_more = "__next" in data or len(rows) == top

    return _clean(rows), has_more


async def _list(
    entity: str,
    *,
    skip: int = 0,
    top: int = DEFAULT_TOP,
    **kwargs: Any,
) -> dict:

    rows, has_more = await _query(entity, top=top, skip=skip, **kwargs)

    output = {
        "entity": entity,
        "count": len(rows),
        "results": rows,
    }

    if has_more:
        output["has_more"] = True
        output["next_skip"] = skip + max(1, min(int(top), MAX_TOP))

    return _finalize(output)


async def _raw(entity: str, **kwargs: Any) -> list:

    rows, _ = await _query(entity, **kwargs)

    return rows


async def _query_all(
    entity: str,
    *,
    page_size: int = 500,
    limit: int = 5000,
    **kwargs: Any,
) -> list:
    """Page through an entity (used for aggregate analysis tools)."""

    rows: list = []
    skip = 0

    while len(rows) < limit:
        page, more = await _query(
            entity,
            top=min(page_size, limit - len(rows)),
            skip=skip,
            max_top=1000,
            **kwargs,
        )
        rows.extend(page)
        skip += len(page)
        if not more or not page:
            break

    return rows


def _nav(value: Any) -> list:
    """Normalize an expanded navigation property to a list."""

    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        return [value]
    return []


_TAG = re.compile(r"<[^>]+>")
_BLOCK = re.compile(r"</?(p|div|li|ul|ol|br|h[1-6]|tr)[^>]*>", re.I)


def _html_to_text(value: Any, limit: int = 8000) -> str | None:

    if not value:
        return None

    import html as _html

    text = _BLOCK.sub("\n", str(value))
    text = _TAG.sub(" ", text)
    text = _html.unescape(text)
    text = re.sub(r"[ \t\r\f\v]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n", text).strip()

    return text[:limit] + (" ..." if len(text) > limit else "")


def _int_id(value: Any, name: str) -> int:

    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        raise ToolError(f"{name} must be a numeric ID.")


# ============================================================
# USE CASE 2: ORG STRUCTURE AND JOB DESCRIPTIONS
# ============================================================

_ORG_LEVELS = {
    # level: (entity, $select, linked-unit navigation or None)
    # Fields verified as visible in the sandbox metadata; *Flx fields and
    # FOLocation address fields are hidden, so links use cust_* navigations.
    "company": ("FOCompany", "externalCode,name,description,country,currency,status,startDate", None),
    "business_unit": ("FOBusinessUnit", "externalCode,name,description,headOfUnit,status,startDate", None),
    "division": ("FODivision", "externalCode,name,description,parent,headOfUnit,status,startDate", "cust_toBusinessUnit"),
    "department": ("FODepartment", "externalCode,name,description,parent,costCenter,headOfUnit,status,startDate", "cust_toDivision"),
    "location": ("FOLocation", "externalCode,name,description,timezone,locationGroup,standardHours,status,startDate", None),
    "job_code": ("FOJobCode", "externalCode,name,description,jobFunction,jobLevel,grade,supervisorLevel,parentJobCode,isFulltimeEmployee,status,startDate", None),
}


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_org_units(
    level: str = "department",
    code: str | None = None,
    name_contains: str | None = None,
    parent_code: str | None = None,
    active_only: bool = True,
    top: int = 50,
    skip: int = 0,
) -> dict:
    """List or look up organization units and the job catalog.

    Args:
        level: company, business_unit, division, department, location
            or job_code.
        code: Exact externalCode to look up.
        name_contains: Substring of the unit name.
        parent_code: Parent unit code (divisions and departments only).
        active_only: Only active units (status A).
        top: Maximum records.
        skip: Pagination offset.
    """

    if level not in _ORG_LEVELS:
        raise ToolError(f"Invalid level. Choose one of {sorted(_ORG_LEVELS)}.")

    entity, fields, link = _ORG_LEVELS[level]
    parts = []

    if code:
        parts.append(f"externalCode eq {_quote(code)}")
    if name_contains:
        parts.append(f"substringof({_quote(name_contains)},name)")
    if parent_code:
        if level not in ("division", "department"):
            raise ToolError("parent_code is only supported for division and department.")
        parts.append(f"parent eq {_quote(parent_code)}")
    if active_only:
        parts.append("status eq 'A'")

    rows, more = await _query(
        entity,
        filter=_and(*parts),
        select=fields + (f",{link}/externalCode,{link}/name" if link else ""),
        expand=link,
        orderby="externalCode",
        top=top,
        skip=skip,
    )

    if link:
        out_key = "business_units" if level == "division" else "divisions"
        for row in rows:
            row[out_key] = [
                {"code": x.get("externalCode"), "name": x.get("name")}
                for x in _nav(row.pop(link, None))
            ]

    output: dict[str, Any] = {"level": level, "count": len(rows), "results": rows}
    if more:
        output["has_more"] = True
        output["next_skip"] = skip + top

    return _finalize(output)


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def analyze_positions(
    department: str | None = None,
    division: str | None = None,
    company: str | None = None,
    include_inactive: bool = False,
    wide_span_threshold: int = 10,
    max_positions: int = 3000,
) -> dict:
    """Analyze the position hierarchy for org-design work: headcount and
    vacancies by department, span of control, hierarchy depth, and
    data-quality issues (missing manager, job code or department).

    Args:
        department: Limit to one department code.
        division: Limit to one division code.
        company: Limit to one legal entity code.
        include_inactive: Include inactive positions.
        wide_span_threshold: Managers with at least this many direct
            report positions are flagged as wide spans.
        max_positions: Safety cap on positions analyzed.
    """

    parts = []
    if department:
        parts.append(f"department eq {_quote(department)}")
    if division:
        parts.append(f"division eq {_quote(division)}")
    if company:
        parts.append(f"company eq {_quote(company)}")
    if not include_inactive:
        parts.append("effectiveStatus eq 'A'")

    positions, departments = await asyncio.gather(
        _query_all(
            "Position",
            filter=_and(*parts),
            select=(
                "code,positionTitle,department,division,company,jobCode,"
                "vacant,effectiveStatus,targetFTE,parentPosition/code"
            ),
            expand="parentPosition",
            limit=max(1, min(int(max_positions), 10000)),
        ),
        _query_all(
            "FODepartment",
            select="externalCode,name",
            limit=5000,
        ),
    )

    dept_names = {d.get("externalCode"): d.get("name") for d in departments}

    def parent_of(p: dict) -> str | None:
        par = p.get("parentPosition")
        if isinstance(par, list):
            par = par[0] if par else None
        return par.get("code") if isinstance(par, dict) else None

    by_code = {p.get("code"): p for p in positions}
    children: dict[str, list[str]] = {}
    for p in positions:
        par = parent_of(p)
        if par:
            children.setdefault(par, []).append(p.get("code"))

    # Hierarchy depth (iterative, cycle-safe)
    depth_cache: dict[str, int] = {}

    def depth(code: str) -> int:
        chain = []
        cur = code
        while cur in by_code and cur not in depth_cache and cur not in chain:
            chain.append(cur)
            cur = parent_of(by_code[cur])
        base = depth_cache.get(cur, 0)
        for node in reversed(chain):
            base += 1
            depth_cache[node] = base
        return depth_cache.get(code, 1)

    depths = [depth(p.get("code")) for p in positions]

    # Span of control (only managers whose position is in scope)
    spans = {
        mgr: len(kids) for mgr, kids in children.items() if mgr in by_code
    }
    span_values = sorted(spans.values())

    def label(code: str) -> dict:
        p = by_code.get(code, {})
        return {
            "position": code,
            "title": p.get("positionTitle"),
            "department": p.get("department"),
            "department_name": dept_names.get(p.get("department")),
        }

    dept_stats: dict[str, dict] = {}
    for p in positions:
        key = p.get("department") or "(none)"
        s = dept_stats.setdefault(key, {
            "department": key,
            "department_name": dept_names.get(key),
            "positions": 0,
            "vacant": 0,
            "target_fte": 0.0,
        })
        s["positions"] += 1
        if p.get("vacant") is True:
            s["vacant"] += 1
        try:
            s["target_fte"] += float(p.get("targetFTE") or 0)
        except (TypeError, ValueError):
            pass

    for s in dept_stats.values():
        s["vacancy_rate_pct"] = round(100 * s["vacant"] / s["positions"], 1)
        s["target_fte"] = round(s["target_fte"], 2)

    total = len(positions)
    vacant = sum(1 for p in positions if p.get("vacant") is True)

    return _finalize({
        "scope": {
            "department": department,
            "division": division,
            "company": company,
            "include_inactive": include_inactive,
            "capped": total >= max_positions,
        },
        "totals": {
            "positions": total,
            "vacant": vacant,
            "vacancy_rate_pct": round(100 * vacant / total, 1) if total else None,
            "departments": len(dept_stats),
            "managers": len(spans),
        },
        "span_of_control": {
            "average": round(sum(span_values) / len(span_values), 2) if span_values else None,
            "median": span_values[len(span_values) // 2] if span_values else None,
            "max": span_values[-1] if span_values else None,
            "managers_with_one_report": sum(1 for v in span_values if v == 1),
            "wide_spans": sorted(
                [{**label(m), "direct_reports": n} for m, n in spans.items() if n >= wide_span_threshold],
                key=lambda x: -x["direct_reports"],
            )[:25],
            "single_report_managers_sample": [
                {**label(m), "only_report": children[m][0]}
                for m, n in sorted(spans.items()) if n == 1
            ][:25],
        },
        "hierarchy": {
            "max_depth": max(depths) if depths else 0,
            "depth_distribution": {
                str(d): depths.count(d) for d in sorted(set(depths))
            },
            "top_level_positions": sum(1 for p in positions if not parent_of(p)),
            "parent_outside_scope": sum(
                1 for p in positions if parent_of(p) and parent_of(p) not in by_code
            ),
        },
        "data_quality": {
            "missing_department": sum(1 for p in positions if not p.get("department")),
            "missing_job_code": sum(1 for p in positions if not p.get("jobCode")),
            "missing_title": sum(1 for p in positions if not p.get("positionTitle")),
            "vacancy_flag_missing": sum(1 for p in positions if p.get("vacant") is None),
            "examples_missing_department": [
                {"position": p.get("code"), "title": p.get("positionTitle")}
                for p in positions if not p.get("department")
            ][:15],
            "examples_missing_job_code": [
                {"position": p.get("code"), "title": p.get("positionTitle"),
                 "department_name": dept_names.get(p.get("department"))}
                for p in positions if not p.get("jobCode")
            ][:15],
        },
        "by_department": sorted(
            dept_stats.values(), key=lambda s: -s["positions"]
        )[:30],
        "highest_vacancy_departments": sorted(
            [s for s in dept_stats.values()
             if s["positions"] >= 5 and s["department"] != "(none)"],
            key=lambda s: (-s["vacancy_rate_pct"], -s["positions"]),
        )[:15],
    })


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_job_profile(
    action: str = "search",
    external_code: str | None = None,
    name_contains: str | None = None,
    active_only: bool = True,
    top: int = 25,
    skip: int = 0,
) -> dict:
    """Search job profiles (Job Profile Builder) or get one profile's full
    job description: long/short description, competencies, skills,
    education and interview questions.

    Args:
        action: search or get.
        external_code: Job profile code (for get).
        name_contains: Substring of the profile name (for search).
        active_only: Only active profiles (search).
        top: Maximum records for search.
        skip: Pagination offset for search.
    """

    if action == "search":

        parts = []
        if name_contains:
            parts.append(f"substringof({_quote(name_contains)},name_defaultValue)")
        if active_only:
            parts.append("status eq 'A'")

        return await _list(
            "JobProfile",
            filter=_and(*parts),
            select=(
                "externalCode,name_defaultValue,name_localized,status,role,"
                "position,draft,lastModifiedDateTime"
            ),
            orderby="externalCode",
            top=top,
            skip=skip,
        )

    if action == "get":

        if not external_code:
            raise ToolError("external_code is required for get.")

        sections = (
            "longDesciptions,shortDesciptions,competencyContents,skillContents,"
            "educationDegreeContents,"
            "interviewQuestionContents,roleNav"
        )

        rows = await _raw(
            "JobProfile",
            filter=f"externalCode eq {_quote(external_code)}",
            expand=sections,
            top=1,
        )

        if not rows:
            raise ToolError(f"Job profile {external_code} not found.")

        jp = rows[0]

        def descs(key: str) -> list:
            return [
                _html_to_text(d.get("desc_localized") or d.get("desc_defaultValue"))
                for d in _nav(jp.get(key))
                if d.get("desc_localized") or d.get("desc_defaultValue")
            ]

        def items(key: str, fields: tuple) -> list:
            return [
                {f: x.get(f) for f in fields if x.get(f) not in (None, "")}
                for x in _nav(jp.get(key))
            ]

        role = _nav(jp.get("roleNav"))

        lookup_failures: list[str] = []

        async def resolve(entity: str, ids: list, fields: str) -> dict:
            ids = [i for i in dict.fromkeys(ids) if i]
            if not ids:
                return {}
            try:
                rows = await _raw(
                    entity,
                    filter=" or ".join(f"externalCode eq {_quote(i)}" for i in ids[:40]),
                    select=fields,
                    top=len(ids[:40]),
                )
            except ToolError:
                lookup_failures.append(entity)
                return {}
            return {r.get("externalCode"): r for r in rows}

        iq_ids = [x.get("entity") for x in _nav(jp.get("interviewQuestionContents"))]
        ed_ids = [x.get("entity") for x in _nav(jp.get("educationDegreeContents"))]
        sk_ids = [x.get("entity") or x.get("competency") for x in _nav(jp.get("skillContents"))]

        iq_map, ed_map, sk_map = await asyncio.gather(
            resolve("InterviewQuestionEntity", iq_ids, "externalCode,question_localized,question_defaultValue,type_localized"),
            resolve("EducationDegreeEntity", ed_ids, "externalCode,degree_localized,degree_defaultValue"),
            resolve("SkillEntity", sk_ids, "externalCode,name_localized,name_defaultValue,category_localized"),
        )

        return _finalize({
            "job_profile": {
                "external_code": jp.get("externalCode"),
                "name": jp.get("name_localized") or jp.get("name_defaultValue"),
                "status": jp.get("status"),
                "draft": jp.get("draft"),
                "role": (
                    {"code": role[0].get("externalCode"),
                     "name": role[0].get("name_localized") or role[0].get("name_defaultValue"),
                     "family": role[0].get("family")}
                    if role else jp.get("role")
                ),
                "position": jp.get("position"),
                "last_modified": jp.get("lastModifiedDateTime"),
            },
            "long_description": descs("longDesciptions"),
            "short_description": descs("shortDesciptions"),
            "competencies": items("competencyContents", ("entity", "order", "sectionType")),
            "skills": [
                {
                    "id": sid,
                    "name": (sk_map.get(sid) or {}).get("name_localized") or (sk_map.get(sid) or {}).get("name_defaultValue"),
                    "category": (sk_map.get(sid) or {}).get("category_localized"),
                    "proficiency": x.get("proLevel_localized"),
                }
                for x in _nav(jp.get("skillContents"))
                for sid in [x.get("entity") or x.get("competency")]
            ],
            "education": [
                (ed_map.get(x.get("entity")) or {}).get("degree_localized")
                or (ed_map.get(x.get("entity")) or {}).get("degree_defaultValue")
                or x.get("entity")
                for x in _nav(jp.get("educationDegreeContents"))
            ],
            "interview_questions": [
                (iq_map.get(x.get("entity")) or {}).get("question_localized")
                or (iq_map.get(x.get("entity")) or {}).get("question_defaultValue")
                or x.get("entity")
                for x in _nav(jp.get("interviewQuestionContents"))
            ],
            "notes": [
                *(
                    [f"Name lookup failed for {', '.join(lookup_failures)}; "
                     "those items show IDs only. Retry in a minute."]
                    if lookup_failures else []
                ),
                "Competency entries are IDs; the competency library "
                "(CompetencyEntity) returns errors in the sandbox, so names "
                "cannot be resolved there.",
            ],
        })

    raise ToolError("Invalid action. Choose search or get.")


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_job_architecture(
    family_code: str | None = None,
    include_job_codes: bool = True,
    include_skills_library: bool = False,
    top: int = 100,
) -> dict:
    """Get the job architecture: job families, the roles in each family,
    and optionally the skills library.

    Args:
        family_code: Only roles in this family.
        include_job_codes: Show the job codes mapped to each role.
        include_skills_library: Also return the skills library.
        top: Maximum roles/skills.
    """

    role_filter = _and(
        "status eq 'A'",
        f"family eq {_quote(family_code)}" if family_code else None,
    )

    tasks = [
        _raw("FamilyEntity", filter="status eq 'A'",
             select="externalCode,name_defaultValue,name_localized,status", top=MAX_TOP),
        _raw(
            "RoleEntity",
            filter=role_filter,
            select="externalCode,name_defaultValue,name_localized,family,subFamily,status"
                   + (",jobCodeMappings/jobCode" if include_job_codes else ""),
            expand="jobCodeMappings" if include_job_codes else None,
            top=top,
        ),
        _raw("FOJobCode", select="externalCode,name", top=1000, max_top=1000)
        if include_job_codes else asyncio.sleep(0, result=[]),
    ]
    if include_skills_library:
        tasks.append(_raw(
            "SkillEntity",
            filter="status eq 'A'",
            select="externalCode,name_localized,category_localized,group_localized,status",
            top=max(top, 200),
            max_top=1000,
        ))

    results = await asyncio.gather(*tasks)
    families, roles, job_codes = results[0], results[1], results[2]
    job_code_names = {j.get("externalCode"): j.get("name") for j in job_codes}

    roles_by_family: dict[str, list] = {}
    for r in roles:
        entry = {
            "code": r.get("externalCode"),
            "name": r.get("name_localized") or r.get("name_defaultValue"),
            "sub_family": r.get("subFamily"),
            "status": r.get("status"),
        }
        if include_job_codes:
            entry["job_codes"] = [
                {"code": m.get("jobCode"), "name": job_code_names.get(m.get("jobCode"))}
                for m in _nav(r.get("jobCodeMappings")) if m.get("jobCode")
            ]
        roles_by_family.setdefault(r.get("family") or "(none)", []).append(entry)

    output: dict[str, Any] = {
        "families": [
            {
                "code": f.get("externalCode"),
                "name": f.get("name_localized") or f.get("name_defaultValue"),
                "status": f.get("status"),
                "roles": roles_by_family.get(f.get("externalCode"), []),
            }
            for f in families
            if not family_code or f.get("externalCode") == family_code
        ],
        "roles_without_family": roles_by_family.get("(none)", []),
    }
    if include_skills_library:
        output["skills_library"] = results[3]

    return _finalize(output)


# ============================================================
# ============================================================
# POSITIONS AND ORG CHART
# ============================================================

_POSITION_FIELDS = (
    "code,positionTitle,jobCode,jobLevel,department,division,businessUnit,"
    "company,location,costCenter,payGrade,employeeClass,positionCriticality,"
    "vacant,effectiveStatus,targetFTE,standardHours,effectiveStartDate,"
    "parentPosition/code,parentPosition/positionTitle"
)


def _position_row(p: dict) -> dict:
    parent = _nav(p.get("parentPosition"))
    row = {k: v for k, v in p.items() if k != "parentPosition"}
    if parent:
        row["parent_position"] = parent[0].get("code")
        row["parent_title"] = parent[0].get("positionTitle")
    return row


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_positions(
    action: str = "search",
    position_code: str | None = None,
    department: str | None = None,
    division: str | None = None,
    company: str | None = None,
    location: str | None = None,
    job_code: str | None = None,
    title_contains: str | None = None,
    vacant_only: bool = False,
    active_only: bool = True,
    top: int = 50,
    skip: int = 0,
) -> dict:
    """Search positions, or get one position with its holder and direct
    reports.

    Actions:
    get: one position (position_code required) with current incumbent(s),
        manager position and direct-report positions.
    search: positions filtered by department, division, company, location,
        job_code, title_contains and/or vacant_only.
    vacant: same filters, vacant positions only.
    children: direct-report positions of position_code.

    Args:
        action: get, search, vacant or children.
        position_code: Position code (get, children).
        department: Department code, e.g. 50150011.
        division: Division code, e.g. MANU.
        company: Legal entity code, e.g. 2200.
        location: Location code.
        job_code: Job code.
        title_contains: Substring of the position title.
        vacant_only: Only vacant positions (search).
        active_only: Only active positions.
        top: Maximum records.
        skip: Pagination offset.
    """

    if action == "get":

        if not position_code:
            raise ToolError("position_code is required for get.")

        code = _quote(position_code)

        positions, holders, children = await asyncio.gather(
            _raw("Position", filter=f"code eq {code}", select=_POSITION_FIELDS,
                 expand="parentPosition", top=5),
            _raw("EmpJob", filter=f"position eq {code}",
                 select="userId,position,jobTitle,managerId,department,division,payGrade,fte,startDate",
                 top=20),
            _raw("Position", filter=f"parentPosition/code eq {code} and effectiveStatus eq 'A'",
                 select="code,positionTitle,department,vacant,effectiveStatus",
                 top=MAX_TOP),
        )

        if not positions:
            raise ToolError(f"Position {position_code} not found.")

        return _finalize({
            "position": _position_row(positions[0]),
            "incumbents": holders,
            "direct_reports": {
                "count": len(children),
                "vacant": sum(1 for c in children if c.get("vacant") is True),
                "positions": children,
            },
        })

    if action in ("search", "vacant", "children"):

        parts = []
        if action == "children":
            if not position_code:
                raise ToolError("position_code is required for children.")
            parts.append(f"parentPosition/code eq {_quote(position_code)}")
        if department:
            parts.append(f"department eq {_quote(department)}")
        if division:
            parts.append(f"division eq {_quote(division)}")
        if company:
            parts.append(f"company eq {_quote(company)}")
        if location:
            parts.append(f"location eq {_quote(location)}")
        if job_code:
            parts.append(f"jobCode eq {_quote(job_code)}")
        if title_contains:
            parts.append(f"substringof({_quote(title_contains)},positionTitle)")
        if vacant_only or action == "vacant":
            parts.append("vacant eq true")
        if active_only:
            parts.append("effectiveStatus eq 'A'")

        rows, more = await _query(
            "Position",
            filter=_and(*parts),
            select=_POSITION_FIELDS,
            expand="parentPosition",
            orderby="code",
            top=top,
            skip=skip,
        )

        output: dict[str, Any] = {
            "action": action,
            "count": len(rows),
            "results": [_position_row(r) for r in rows],
        }
        if more:
            output["has_more"] = True
            output["next_skip"] = skip + top
        return _finalize(output)

    raise ToolError("Invalid action. Choose get, search, vacant or children.")


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_org_chart(
    position_code: str,
    depth: int = 2,
    max_nodes: int = 300,
) -> dict:
    """Get the org chart below a position: every position down to `depth`
    levels, with title, department, vacancy and span of control, plus
    totals for the subtree. Use it to study or redesign one part of the
    organization.

    Args:
        position_code: Top position of the chart, e.g. 49999990.
        depth: Levels below the top position (1-6).
        max_nodes: Safety cap on positions returned.
    """

    depth = max(1, min(int(depth), 6))
    max_nodes = max(1, min(int(max_nodes), 1000))

    positions, departments = await asyncio.gather(
        _query_all(
            "Position",
            filter="effectiveStatus eq 'A'",
            select="code,positionTitle,department,jobCode,jobLevel,vacant,parentPosition/code",
            expand="parentPosition",
            limit=10000,
        ),
        _query_all("FODepartment", select="externalCode,name", limit=5000),
    )

    dept_names = {d.get("externalCode"): d.get("name") for d in departments}
    by_code = {p.get("code"): p for p in positions}

    if position_code not in by_code:
        raise ToolError(f"Active position {position_code} not found.")

    children: dict[str, list[str]] = {}
    for p in positions:
        parent = _nav(p.get("parentPosition"))
        if parent and parent[0].get("code"):
            children.setdefault(parent[0]["code"], []).append(p.get("code"))

    count = 0
    truncated = False
    stats = {"positions": 0, "vacant": 0, "managers": 0, "levels": 0}

    def build(code: str, level: int) -> dict:
        nonlocal count, truncated
        count += 1
        p = by_code.get(code, {})
        kids = sorted(children.get(code, []))
        stats["positions"] += 1
        stats["levels"] = max(stats["levels"], level)
        if p.get("vacant") is True:
            stats["vacant"] += 1
        if kids:
            stats["managers"] += 1
        node: dict[str, Any] = {
            "position": code,
            "title": p.get("positionTitle"),
            "department": p.get("department"),
            "department_name": dept_names.get(p.get("department")),
            "job_level": p.get("jobLevel"),
            "vacant": p.get("vacant"),
            "direct_reports": len(kids),
        }
        if kids and level < depth:
            node["reports"] = []
            for kid in kids:
                if count >= max_nodes:
                    truncated = True
                    break
                node["reports"].append(build(kid, level + 1))
        return node

    tree = build(position_code, 0)

    return _finalize({
        "root": position_code,
        "depth": depth,
        "subtree_totals": {
            **stats,
            "vacancy_rate_pct": round(100 * stats["vacant"] / stats["positions"], 1),
        },
        "truncated": truncated,
        "org_chart": tree,
    })


# ============================================================
# JOB PROFILE REVIEW
# ============================================================

_PROFILE_SECTIONS = {
    "long_description": "longDesciptions",
    "short_description": "shortDesciptions",
    "competencies": "competencyContents",
    "skills": "skillContents",
    "education": "educationDegreeContents",
    "interview_questions": "interviewQuestionContents",
}


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def review_job_profiles(
    name_contains: str | None = None,
    role_code: str | None = None,
    only_incomplete: bool = False,
    top: int = 100,
    skip: int = 0,
) -> dict:
    """Check job profiles for completeness: which sections each profile
    has (description, competencies, skills, education, interview
    questions, role) and a summary of the gaps. Use it
    to find job descriptions that need work.

    Args:
        name_contains: Substring of the profile name.
        role_code: Only profiles for this role.
        only_incomplete: Return only profiles missing at least one section.
        top: Profiles to check (max 200 per call; page with skip).
        skip: Pagination offset.
    """

    parts = ["status eq 'A'"]
    if name_contains:
        parts.append(f"substringof({_quote(name_contains)},name_defaultValue)")
    if role_code:
        parts.append(f"role eq {_quote(role_code)}")

    navs = list(_PROFILE_SECTIONS.values())

    rows, more = await _query(
        "JobProfile",
        filter=_and(*parts),
        select="externalCode,name_defaultValue,role,position,lastModifiedDateTime,"
               + ",".join(f"{n}/externalCode" for n in navs),
        expand=",".join(navs),
        orderby="externalCode",
        top=top,
        skip=skip,
        max_top=200,
    )

    profiles = []
    gap_counts = {k: 0 for k in _PROFILE_SECTIONS}
    gap_counts["role"] = 0

    for jp in rows:
        sections = {k: len(_nav(jp.get(n))) for k, n in _PROFILE_SECTIONS.items()}
        missing = [k for k, v in sections.items() if v == 0]
        if not jp.get("role"):
            missing.append("role")
        for k in missing:
            gap_counts[k] += 1
        if only_incomplete and not missing:
            continue
        profiles.append({
            "code": jp.get("externalCode"),
            "name": jp.get("name_defaultValue"),
            "missing": missing,
            "completeness_pct": round(
                100 * (len(_PROFILE_SECTIONS) + 1 - len(missing)) / (len(_PROFILE_SECTIONS) + 1)
            ),
        })

    output: dict[str, Any] = {
        "profiles_checked": len(rows),
        "gaps_summary": {
            f"missing_{k}": v for k, v in gap_counts.items()
        },
        "complete_profiles": sum(1 for p in profiles if not p["missing"])
            if not only_incomplete else None,
        "count": len(profiles),
        "profiles": profiles,
    }
    if more:
        output["has_more"] = True
        output["next_skip"] = skip + min(top, 200)
    return _finalize(output)


# ============================================================
# WRITE-BACK: JOB DESCRIPTION UPDATE
# ============================================================

def _text_to_html(text: str) -> str:
    import html as _html

    if re.search(r"<(p|ul|li|div|br|h[1-6])\b", text, re.I):
        return text  # already HTML

    blocks = []
    bullets: list[str] = []

    def flush():
        if bullets:
            blocks.append("<ul>" + "".join(f"<li>{_html.escape(b)}</li>" for b in bullets) + "</ul>")
            bullets.clear()

    for line in text.splitlines():
        line = line.strip()
        if not line:
            flush()
            continue
        if line[:2] in ("- ", "* ", "• "):
            bullets.append(line[2:].strip())
            continue
        flush()
        if line.startswith("#"):
            blocks.append(f"<p><strong>{_html.escape(line.lstrip('# '))}</strong></p>")
        else:
            blocks.append(f"<p>{_html.escape(line)}</p>")
    flush()
    return "\n".join(blocks)


@mcp.tool(annotations={"readOnlyHint": False, "destructiveHint": True, "openWorldHint": True})
async def update_job_profile_description(
    external_code: str,
    new_description: str,
    locale: str = "en_US",
    dry_run: bool = True,
) -> dict:
    """Replace the long description of a job profile in SuccessFactors.

    ALWAYS call with dry_run=True first, show the before/after preview to
    the user, and call with dry_run=False only after the user explicitly
    approves. Sending also requires ENABLE_WRITES=true on the server.

    Args:
        external_code: Job profile code, e.g. 1002730.
        new_description: New description as plain text (lines starting
            with "- " become bullets, "#" lines become headings) or HTML.
        locale: Language to write, e.g. en_US.
        dry_run: True = preview only; False = write to SuccessFactors.
    """

    if not re.fullmatch(r"[a-z]{2}_[A-Z]{2}", locale):
        raise ToolError("locale must look like en_US.")
    if not new_description or len(new_description.strip()) < 50:
        raise ToolError("new_description is too short to be a job description.")

    rows = await _raw(
        "JobProfile",
        filter=f"externalCode eq {_quote(external_code)}",
        select="externalCode,name_defaultValue,longDesciptions",
        expand="longDesciptions",
        top=1,
    )
    if not rows:
        raise ToolError(f"Job profile {external_code} not found.")

    jp = rows[0]
    current = _nav(jp.get("longDesciptions"))
    if not current or not current[0].get("externalCode"):
        raise ToolError(
            "This profile has no long-description record to update; "
            "add the section in Job Profile Builder first."
        )

    record = current[0]
    html_body = _text_to_html(new_description)

    payload = {
        "__metadata": {
            "uri": (
                "JobProfileLocalizedData("
                f"JobProfile_externalCode={_quote(external_code)},"
                f"externalCode={_quote(record['externalCode'])})"
            ),
            "type": "SFOData.JobProfileLocalizedData",
        },
        f"desc_{locale}": html_body,
    }

    preview = {
        "job_profile": external_code,
        "name": jp.get("name_defaultValue"),
        "locale": locale,
        "current_description": _html_to_text(
            record.get("desc_localized") or record.get("desc_defaultValue")
        ),
        "new_description": _html_to_text(html_body),
        "odata_request": {"method": "POST", "path": "/upsert", "body": payload},
    }

    if dry_run:
        return _finalize({"dry_run": True, **preview,
                          "next_step": "Show this to the user; call again with dry_run=False only after explicit approval."})

    if not ENABLE_WRITES:
        return _finalize({"dry_run": True, "writes_enabled": False, **preview,
                          "message": "Writes are disabled on this server (set ENABLE_WRITES=true)."})

    result = await _request(
        _get_client(), BASE_URL, "upsert", {"$format": "json"}, json_body=payload,
    )
    statuses = [
        {k: r.get(k) for k in ("status", "message", "httpCode", "key")}
        for r in _nav((result.get("d") or {}).get("results", result.get("d")))
    ]
    ok = all((s.get("status") or "").upper() == "OK" for s in statuses) and statuses

    return _finalize({
        "dry_run": False,
        "written": bool(ok),
        "sap_response": statuses or result,
        **{k: preview[k] for k in ("job_profile", "name", "locale")},
    })


# HEALTH CHECK
# ============================================================

@mcp.custom_route("/health", methods=["GET"])
async def health(request: Request) -> JSONResponse:

    return JSONResponse({
        "status": "ok",
        "server": "SAP SuccessFactors MCP - Use Case 2",
        "writes_enabled": ENABLE_WRITES,
        "tools": len(await mcp.list_tools()),
    })


# ============================================================
# CLEANUP
# ============================================================

async def _close_clients() -> None:

    global _client

    if _client is not None:
        await _client.aclose()
        _client = None


# ============================================================
# START SERVER
# ============================================================

def main() -> None:

    app = mcp.http_app(path="/mcp")

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=PORT,
        log_level="info",
    )


if __name__ == "__main__":
    main()
