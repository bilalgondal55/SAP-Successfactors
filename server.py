
"""SAP SuccessFactors MCP Server.

Provides:
- Existing Foundation API: get_users
- Employee Central APIs: six read-only HR tools
- Recruiting (Use Case 4 - candidate screening): requisitions,
  screening candidates, candidate profiles, pipeline statuses
- Org structure & job descriptions (Use Case 2): org units,
  position analytics, job profiles, job architecture

Authentication:
SAP_API_KEY environment variable -> HTTP APIKey header.

MCP endpoint: /mcp
Health endpoint: /health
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

FOUNDATION_BASE_URL = os.getenv(
    "SAP_BASE_URL",
    "https://sandbox.api.sap.com/successfactorsfoundation/odata/v2"
).strip()

EC_BASE_URL = os.getenv(
    "SAP_EC_BASE_URL",
    "https://sandbox.api.sap.com/successfactors/odata/v2"
).strip()

PORT = int(os.getenv("PORT", "8000"))
DEFAULT_TOP = 25
MAX_TOP = 100

MAX_CHARS = int(os.getenv("MAX_RESPONSE_CHARS", "60000"))
HTTP_TIMEOUT = float(os.getenv("SF_TIMEOUT_SECONDS", "30"))

ENABLE_COMPENSATION = (
    os.getenv("ENABLE_COMPENSATION", "false").lower() == "true"
)

_MS_DATE = re.compile(r"^/Date\((-?\d+)([+-]\d+)?\)/$")
_DATE_ONLY = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_foundation_client: httpx.AsyncClient | None = None
_ec_client: httpx.AsyncClient | None = None

# ============================================================
# MCP INITIALIZATION
# ============================================================

mcp = FastMCP(
    name="SAP SuccessFactors MCP",
    instructions=(
        "Read-only SAP SuccessFactors MCP server. "
        "Provides Foundation user lookup and Employee Central tools "
        "for employee profiles, personal information, employment, "
        "positions, time off, and compensation. "
        "Use employee user IDs for employee-specific requests. "
        "Only retrieve information the caller is authorized to access. "
        "No write operations are available."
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


def _get_foundation_client() -> httpx.AsyncClient:
    global _foundation_client

    if _foundation_client is None:
        _foundation_client = httpx.AsyncClient(
            headers={
                "APIKey": _get_api_key(),
                "Accept": "application/json",
            },
            timeout=HTTP_TIMEOUT,
        )

    return _foundation_client


def _get_ec_client() -> httpx.AsyncClient:
    global _ec_client

    if _ec_client is None:
        _ec_client = httpx.AsyncClient(
            headers={
                "APIKey": _get_api_key(),
                "Accept": "application/json",
            },
            timeout=HTTP_TIMEOUT,
        )

    return _ec_client


async def _request(
    client: httpx.AsyncClient,
    base_url: str,
    entity: str,
    params: dict[str, Any] | None = None,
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

    for attempt in range(3):

        try:
            response = await client.get(url)

        except httpx.TimeoutException:
            if attempt == 2:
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
            if attempt < 2:
                await asyncio.sleep(5 * (attempt + 1) if rate_limited else 1.5 * (attempt + 1))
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
# EXISTING FOUNDATION API
# ============================================================

@mcp.tool(annotations={"readOnlyHint": True})
async def get_users(top: int = 20) -> dict:
    """Retrieve users from SAP SuccessFactors Foundation API.

    Args:
        top: Maximum number of users to retrieve.
    """

    top = max(1, min(int(top), MAX_TOP))

    data = await _request(
        _get_foundation_client(),
        FOUNDATION_BASE_URL,
        "User",
        {
            "$format": "json",
            "$top": top,
        },
    )

    return data.get("d", data)


# ============================================================
# EMPLOYEE CENTRAL ENTITY CONFIGURATION
# ============================================================

ENTITIES = {
    "employee_profile": {
        "PerPerson",
        "EmpJob",
        "EPPublicProfile",
        "Background_Education",
        "Background_OutsideWorkExperience",
        "Background_InsideWorkExperience",
        "Background_Languages",
        "Background_Certificates",
        "Background_Awards",
        "Background_Courses",
        "Background_Memberships",
    },

    "personal_information": {
        "PerPerson",
        "PerPersonal",
        "PerEmail",
        "PerPhone",
        "PerEmergencyContacts",
        "PerAddressDEFLT",
    },

    "employment_information": {
        "EmpEmployment",
        "EmpJob",
        "EmpJobRelationships",
        "EmpEmploymentTermination",
        "PersonEmpTerminationInfo",
        "EmpWorkPermit",
    },

    "position_information": {
        "Position",
        "EmpJob",
        "PositionRequisitionStatus",
    },

    "time_off": {
        "EmployeeTime",
        "EmployeeTimeAccountBalance",
        "TimeAccount",
        "TimeType",
        "TimeAccountType",
        "HolidayCalendar",
    },
}

# Use Case 4: Testing, assessments and candidate screening
ENTITIES["recruiting_screening"] = {
    "JobRequisition",
    "JobRequisitionLocale",
    "JobRequisitionOperator",
    "JobReqScreeningQuestion",
    "JobReqScreeningQuestionChoice",
    "Candidate",
    "CandidateBackground_Education",
    "CandidateBackground_OutsideWorkExperience",
    "CandidateBackground_InsideWorkExperience",
    "JobApplication",
    "JobApplicationStatus",
    "JobApplicationComments",
    "JobApplicationQuestionResponse",
    "JobApplicationAssessmentOrder",
    "JobApplicationAssessmentReport",
    "JobApplicationAssessmentReportDetail",
}

# Use Case 2: Organizational structuring and job descriptions
ENTITIES["org_structure"] = {
    "FOCompany",
    "FOBusinessUnit",
    "FODivision",
    "FODepartment",
    "FOLocation",
    "FOJobCode",
    "Position",
    "EmpJob",
    "FamilyEntity",
    "RoleEntity",
    "JobProfile",
    "JobProfileLocalizedData",
    "SkillEntity",
}

if ENABLE_COMPENSATION:
    ENTITIES["compensation"] = {
        "EmpCompensation",
        "EmpPayCompRecurring",
        "EmpPayCompNonRecurring",
        "RecurringDeduction",
    }

ALLOWED_ENTITIES = set().union(*ENTITIES.values())


BACKGROUND_SECTIONS = {
    "education": "Background_Education",
    "outside_work_experience": "Background_OutsideWorkExperience",
    "inside_work_experience": "Background_InsideWorkExperience",
    "languages": "Background_Languages",
    "certificates": "Background_Certificates",
    "awards": "Background_Awards",
    "courses": "Background_Courses",
    "memberships": "Background_Memberships",
}


# ============================================================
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
        _get_ec_client(),
        EC_BASE_URL,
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
# TOOL 1: EMPLOYEE PROFILE
# ============================================================

@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_employee_profile(
    user_id: str,
    include_background: bool = True,
    background_sections: list[str] | None = None,
) -> dict:
    """Get employee profile, current job, and optional background.

    Args:
        user_id: SuccessFactors employee user ID.
        include_background: Include education and other background data.
        background_sections: Optional subset of education, languages,
            certificates, awards, courses, memberships,
            outside_work_experience, inside_work_experience.
    """

    person_task = _raw(
        "PerPerson",
        filter=f"personIdExternal eq {_quote(user_id)}",
        expand="personalInfoNav,emailNav,phoneNav",
    )

    job_task = _raw(
        "EmpJob",
        filter=f"userId eq {_quote(user_id)}",
    )

    person, job = await asyncio.gather(
        person_task,
        job_task
    )

    result = {
        "person": person,
        "current_job": job,
    }

    if include_background:

        sections = background_sections or [
            "education",
            "languages",
            "certificates",
        ]

        invalid = [
            section
            for section in sections
            if section not in BACKGROUND_SECTIONS
        ]

        if invalid:
            raise ToolError(
                f"Unknown background sections: {invalid}"
            )

        values = await asyncio.gather(*[
            _raw(
                BACKGROUND_SECTIONS[section],
                filter=f"userId eq {_quote(user_id)}",
            )
            for section in sections
        ])

        result["background"] = dict(
            zip(sections, values)
        )

    result["public_profile"] = await _list(
        "EPPublicProfile",
        filter=f"userId eq {_quote(user_id)}",
    )

    return _finalize(result)


# ============================================================
# TOOL 2: PERSONAL INFORMATION
# ============================================================

@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_personal_information(
    person_id_external: str,
    include_history: bool = False,
) -> dict:
    """Get employee personal details, email, phone, emergency contacts,
    and home addresses.

    Args:
        person_id_external: Employee person ID.
        include_history: Include historical effective-dated records.
    """

    person_filter = (
        f"personIdExternal eq {_quote(person_id_external)}"
    )

    personal_extra = (
        {
            "fromDate": "1900-01-01",
            "toDate": "9999-12-31",
        }
        if include_history else None
    )

    personal, person, emails, phones, emergency, addresses = (
        await asyncio.gather(

            _list(
                "PerPersonal",
                filter=person_filter,
                extra=personal_extra,
            ),

            _list(
                "PerPerson",
                filter=person_filter,
            ),

            _list(
                "PerEmail",
                filter=person_filter,
            ),

            _list(
                "PerPhone",
                filter=person_filter,
            ),

            _list(
                "PerEmergencyContacts",
                filter=person_filter,
            ),

            _list(
                "PerAddressDEFLT",
                filter=person_filter,
            ),
        )
    )

    return _finalize({
        "personal_information": personal,
        "person": person,
        "emails": emails,
        "phones": phones,
        "emergency_contacts": emergency,
        "home_addresses": addresses,
    })


# ============================================================
# TOOL 3: EMPLOYMENT INFORMATION
# ============================================================

@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_employment_information(
    user_id: str,
    action: str = "summary",
    as_of_date: str | None = None,
    manager_user_id: str | None = None,
    department: str | None = None,
    top: int = 50,
    skip: int = 0,
) -> dict:
    """Get employment information.

    Actions:
    summary, current_job, job_history, relationships,
    direct_reports, department, termination, work_permits.

    Args:
        user_id: Employee user ID.
        action: Employment operation.
        as_of_date: Optional YYYY-MM-DD date.
        manager_user_id: Manager ID for direct reports.
        department: Department code.
        top: Maximum records.
        skip: Pagination offset.
    """

    filt = f"userId eq {_quote(user_id)}"

    if action == "summary":

        return await _list(
            "EmpEmployment",
            filter=f"personIdExternal eq {_quote(user_id)}",
            expand="jobInfoNav",
        )

    if action == "current_job":

        extra = (
            {"asOfDate": as_of_date}
            if as_of_date else None
        )

        return await _list(
            "EmpJob",
            filter=filt,
            extra=extra,
        )

    if action == "job_history":

        return await _list(
            "EmpJob",
            filter=filt,
            orderby="startDate desc",
            top=top,
            skip=skip,
            extra={
                "fromDate": "1900-01-01",
                "toDate": "9999-12-31",
            },
        )

    if action == "relationships":

        return await _list(
            "EmpJobRelationships",
            filter=filt,
        )

    if action == "direct_reports":

        manager = manager_user_id or user_id

        return await _list(
            "EmpJob",
            filter=f"managerId eq {_quote(manager)}",
            select=(
                "userId,jobTitle,jobCode,department,"
                "division,location,emplStatus,startDate,position"
            ),
            top=top,
        )

    if action == "department":

        if not department:
            raise ToolError(
                "department is required for department action."
            )

        return await _list(
            "EmpJob",
            filter=f"department eq {_quote(department)}",
            top=top,
            skip=skip,
            select=(
                "userId,jobTitle,jobCode,location,"
                "managerId,emplStatus,startDate"
            ),
        )

    if action == "termination":

        summary, records = await asyncio.gather(

            _list(
                "PersonEmpTerminationInfo",
                filter=f"personIdExternal eq {_quote(user_id)}",
            ),

            _list(
                "EmpEmploymentTermination",
                filter=f"personIdExternal eq {_quote(user_id)}",
            ),
        )

        return _finalize({
            "summary": summary,
            "termination_records": records,
        })

    if action == "work_permits":

        return await _list(
            "EmpWorkPermit",
            filter=filt,
        )

    raise ToolError(
        "Invalid action. Choose summary, current_job, job_history, "
        "relationships, direct_reports, department, termination, "
        "or work_permits."
    )


# ============================================================
# TOOL 4: POSITION INFORMATION
# ============================================================

@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_position_information(
    action: str = "search",
    position_code: str | None = None,
    department: str | None = None,
    location: str | None = None,
    job_code: str | None = None,
    title_contains: str | None = None,
    vacant_only: bool = False,
    active_only: bool = True,
    parent_position_code: str | None = None,
    top: int = 50,
    skip: int = 0,
) -> dict:
    """Get or search organizational positions.

    Actions: get, search, vacant, child_positions, requisition_status.
    """

    if action == "get":

        if not position_code:
            raise ToolError(
                "position_code is required."
            )

        position, holders = await asyncio.gather(

            _list(
                "Position",
                filter=f"code eq {_quote(position_code)}",
            ),

            _list(
                "EmpJob",
                filter=f"position eq {_quote(position_code)}",
                select="userId,jobTitle,emplStatus,startDate",
            ),
        )

        return _finalize({
            "position": position,
            "incumbents": holders,
        })

    if action in ("search", "vacant"):

        parts = []

        if department:
            parts.append(
                f"department eq {_quote(department)}"
            )

        if location:
            parts.append(
                f"location eq {_quote(location)}"
            )

        if job_code:
            parts.append(
                f"jobCode eq {_quote(job_code)}"
            )

        if title_contains:
            parts.append(
                f"substringof({_quote(title_contains)},positionTitle)"
            )

        if vacant_only or action == "vacant":
            parts.append("vacant eq true")

        if active_only:
            parts.append("effectiveStatus eq 'A'")

        return await _list(
            "Position",
            filter=_and(*parts),
            top=top,
            skip=skip,
        )

    if action == "child_positions":

        if not parent_position_code:
            raise ToolError(
                "parent_position_code is required."
            )

        return await _list(
            "Position",
            filter=(
                f"parentPosition/code eq "
                f"{_quote(parent_position_code)}"
            ),
            top=top,
            skip=skip,
        )

    if action == "requisition_status":

        return await _list(
            "PositionRequisitionStatus",
            top=top,
            skip=skip,
        )

    raise ToolError(
        "Invalid action. Choose get, search, vacant, "
        "child_positions, or requisition_status."
    )


# ============================================================
# TOOL 5: TIME OFF INFORMATION
# ============================================================

@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_time_off_information(
    action: str = "requests",
    user_id: str | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
    status: str | None = None,
    time_type: str | None = None,
    as_of_date: str | None = None,
    time_account_type: str | None = None,
    include_closed: bool = False,
    top: int = 50,
    skip: int = 0,
) -> dict:
    """Retrieve leave requests, balances, time accounts,
    time types, account types, and holiday calendars.

    Actions:
    requests, pending_requests, balances, accounts,
    time_types, account_types, holiday_calendars.
    """

    if action in ("requests", "pending_requests"):

        parts = []

        if user_id:
            parts.append(
                f"userId eq {_quote(user_id)}"
            )

        if from_date:
            parts.append(
                f"startDate ge {_date_literal(from_date)}"
            )

        if to_date:
            parts.append(
                f"startDate le {_date_literal(to_date)}"
            )

        actual_status = (
            "PENDING"
            if action == "pending_requests"
            else status
        )

        if actual_status:
            parts.append(
                f"approvalStatus eq {_quote(actual_status.upper())}"
            )

        if time_type:
            parts.append(
                f"timeType eq {_quote(time_type)}"
            )

        return await _list(
            "EmployeeTime",
            filter=_and(*parts),
            expand="timeTypeNav",
            orderby="startDate desc",
            top=top,
            skip=skip,
        )

    if action == "balances":

        if not user_id:
            raise ToolError(
                "user_id is required for balances."
            )

        filt = _and(
            f"userId eq {_quote(user_id)}",
            (
                f"timeAccountType eq {_quote(time_account_type)}"
                if time_account_type else None
            ),
        )

        extra = (
            {"asOfDate": as_of_date}
            if as_of_date and _DATE_ONLY.fullmatch(as_of_date)
            else None
        )

        if as_of_date and not extra:
            raise ToolError(
                "as_of_date must be YYYY-MM-DD."
            )

        return await _list(
            "EmployeeTimeAccountBalance",
            filter=filt,
            extra=extra,
            top=top,
            skip=skip,
        )

    if action == "accounts":

        if not user_id:
            raise ToolError(
                "user_id is required for accounts."
            )

        filt = _and(
            f"userId eq {_quote(user_id)}",
            (
                None
                if include_closed
                else "accountClosed eq false"
            ),
        )

        return await _list(
            "TimeAccount",
            filter=filt,
            top=top,
            skip=skip,
        )

    if action == "time_types":

        return await _list(
            "TimeType",
            top=top,
            skip=skip,
        )

    if action == "account_types":

        return await _list(
            "TimeAccountType",
            top=top,
            skip=skip,
        )

    if action == "holiday_calendars":

        return await _list(
            "HolidayCalendar",
            top=top,
            skip=skip,
        )

    raise ToolError(
        "Invalid action. Choose requests, pending_requests, "
        "balances, accounts, time_types, account_types, "
        "or holiday_calendars."
    )


# ============================================================
# TOOL 6: COMPENSATION INFORMATION
# ============================================================

@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_compensation_information(
    user_id: str,
    action: str = "summary",
    as_of_date: str | None = None,
    include_history: bool = False,
    from_date: str | None = None,
    to_date: str | None = None,
) -> dict:
    """Retrieve employee compensation information.

    Actions:
    summary, recurring_pay, non_recurring_pay,
    recurring_deductions.

    Requires ENABLE_COMPENSATION=true.
    """

    if not ENABLE_COMPENSATION:

        return {
            "enabled": False,
            "message": (
                "Compensation access is disabled. "
                "Set ENABLE_COMPENSATION=true to enable it."
            ),
        }

    history = (
        {
            "fromDate": "1900-01-01",
            "toDate": "9999-12-31",
        }
        if include_history else None
    )

    if as_of_date:

        if not _DATE_ONLY.fullmatch(as_of_date):
            raise ToolError(
                "as_of_date must be YYYY-MM-DD."
            )

        history = {
            "asOfDate": as_of_date,
        }

    filt = f"userId eq {_quote(user_id)}"

    if action == "summary":

        return await _list(
            "EmpCompensation",
            filter=filt,
            expand="empPayCompRecurringNav",
            extra=history,
        )

    if action == "recurring_pay":

        return await _list(
            "EmpPayCompRecurring",
            filter=filt,
            extra=history,
        )

    if action == "non_recurring_pay":

        parts = [filt]

        if from_date:
            parts.append(
                f"payDate ge {_date_literal(from_date)}"
            )

        if to_date:
            parts.append(
                f"payDate le {_date_literal(to_date)}"
            )

        return await _list(
            "EmpPayCompNonRecurring",
            filter=_and(*parts),
            orderby="payDate desc",
        )

    if action == "recurring_deductions":

        return await _list(
            "RecurringDeduction",
            filter=filt,
        )

    raise ToolError(
        "Invalid action. Choose summary, recurring_pay, "
        "non_recurring_pay, or recurring_deductions."
    )


# ============================================================
# USE CASE 4: CANDIDATE SCREENING (RECRUITING)
# ============================================================
#
# Sandbox/tenant notes verified against the live API:
# - JobApplicationQuestionResponse, JobReqScreeningQuestion and
#   JobApplicationInterview return no rows when listed directly even
#   though $count is non-zero; they must be read through $expand on the
#   parent (JobApplication / JobRequisition).
# - Protected characteristics (gender, ethnicity, veteran, disability,
#   date of birth) are deliberately never selected, so the AI cannot
#   use them when screening.

_REQ_LIST_FIELDS = (
    "jobReqId,internalStatus,deleted,country,jobCode,departmentCode,"
    "divisionCode,locationCode,numberOpenings,openingsFilled,"
    "createdDateTime,age,timeToFill,statusSetId,templateType,"
    "jobReqLocale/locale,jobReqLocale/jobTitle"
)

_APP_FIELDS = (
    "applicationId,candidateId,jobReqId,firstName,lastName,status,"
    "appStatusSetItemId,averageRating,currentTitle,country,city,"
    "sourceLabel,formerEmployee,dateAvail,lastModifiedDateTime"
)

_CANDIDATE_FIELDS = (
    "candidateId,firstName,lastName,currentTitle,country,city,"
    "externalCandidate,candidateLocale,dateofAvailability,"
    "creationDateTime,lastModifiedDateTime"
)

_SCREENING_NOTES = [
    "Screening answers come with the question text and the expected "
    "answer, so they can be scored per candidate.",
    "Per-question weights and knockout flags (JobReqScreeningQuestion) "
    "are not returned by the sandbox; the pre-score weights every "
    "question equally.",
    "Assessment/test results (JobApplicationAssessmentOrder/Report/"
    "ReportDetail) are empty in the sandbox: no test vendor is connected.",
    "Resume files are listed, but their content cannot be downloaded in "
    "the sandbox.",
]


def _title_of(req: dict, locale: str = "en_US") -> str | None:

    locales = _nav(req.get("jobReqLocale"))
    for loc in locales:
        if loc.get("locale") == locale and loc.get("jobTitle"):
            return loc["jobTitle"]
    for loc in locales:
        if loc.get("jobTitle"):
            return loc["jobTitle"]
    return None


def _score_answer(resp: dict) -> bool | None:
    """True/False if the answer can be compared with the expected answer."""

    answer = (resp.get("answer") or resp.get("questionResponse") or "").strip()
    expected = (resp.get("expectedAnswer") or "").strip()
    qtype = (resp.get("type") or "").upper()

    if not answer:
        return False if expected else None

    if "NUMERIC" in qtype or "RATING" in qtype:
        try:
            value = float(answer)
            target = float(resp.get("expectedAnswerValue"))
        except (TypeError, ValueError):
            return None
        direction = (resp.get("highLow") or "").upper()
        if direction.startswith("H"):
            return value >= target
        if direction.startswith("L"):
            return value <= target
        return value == target

    if expected:
        return answer.casefold() == expected.casefold()

    return None


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_requisitions(
    action: str = "list",
    job_req_id: str | None = None,
    live_only: bool = True,
    status: str | None = "Approved",
    country: str | None = None,
    title_contains: str | None = None,
    locale: str = "en_US",
    top: int = 25,
    skip: int = 0,
) -> dict:
    """List open job requisitions, or get one requisition's full context
    (job description text, hiring team, pipeline stages, screening questions).

    Actions:
    list: requisitions with title and applicant count.
    get: one requisition (job_req_id required) with everything the AI needs
        to screen candidates against it.

    Args:
        action: list or get.
        job_req_id: Requisition ID (for get).
        live_only: Exclude requisitions flagged as deleted.
        status: internalStatus filter, e.g. Approved, Pre-approved, Closed.
            Pass empty to disable.
        country: Country name filter, e.g. "United States".
        title_contains: Case-insensitive filter on the job title.
        locale: Preferred language for the title and description.
        top: Maximum records for list.
        skip: Pagination offset for list.
    """

    if action == "list":

        parts = []
        if status:
            parts.append(f"internalStatus eq {_quote(status)}")
        if country:
            parts.append(f"country eq {_quote(country)}")

        # The `deleted` flag is a picklist label that cannot be filtered
        # server-side (returns no rows), and the title lives on the locale
        # child, so both filters run here after fetching the candidate set.
        rows = await _query_all(
            "JobRequisition",
            filter=_and(*parts),
            select=_REQ_LIST_FIELDS + ",jobApplications/applicationId",
            expand="jobReqLocale,jobApplications",
            orderby="jobReqId desc",
            limit=2000,
        )

        if live_only:
            rows = [r for r in rows if (r.get("deleted") or "").lower() != "deleted"]

        results = []
        for req in rows:
            title = _title_of(req, locale)
            if title_contains and title_contains.casefold() not in (title or "").casefold():
                continue
            results.append({
                "job_req_id": req.get("jobReqId"),
                "title": title,
                "status": req.get("internalStatus"),
                "country": req.get("country"),
                "department": req.get("departmentCode"),
                "division": req.get("divisionCode"),
                "location": req.get("locationCode"),
                "job_code": req.get("jobCode"),
                "openings": req.get("numberOpenings"),
                "openings_filled": req.get("openingsFilled"),
                "created": req.get("createdDateTime"),
                "days_open": req.get("age"),
                "applicants": len(_nav(req.get("jobApplications"))),
            })

        total = len(results)
        results = results[skip:skip + top]
        output: dict[str, Any] = {"total_matching": total, "count": len(results), "results": results}
        if skip + top < total:
            output["has_more"] = True
            output["next_skip"] = skip + top
        return _finalize(output)

    if action == "get":

        if not job_req_id:
            raise ToolError("job_req_id is required for get.")

        req_id = _int_id(job_req_id, "job_req_id")

        req_rows, operators, locales = await asyncio.gather(
            _raw(
                "JobRequisition",
                filter=f"jobReqId eq {req_id}",
                expand="jobReqScreeningQuestions",
                top=1,
            ),
            _raw(
                "JobRequisitionOperator",
                filter=f"jobReqId eq {req_id}",
                select="operatorRole,usersSysId,firstName,lastName,email,isOwner",
                top=MAX_TOP,
            ),
            _raw(
                "JobRequisitionLocale",
                filter=f"jobReqId eq {req_id}",
                select=(
                    "locale,jobTitle,externalTitle,jobDescription,"
                    "externalJobDescription,status"
                ),
                top=20,
            ),
        )

        if not req_rows:
            raise ToolError(f"Requisition {req_id} not found.")

        req = req_rows[0]
        questions = _nav(req.pop("jobReqScreeningQuestions", None))

        # Each application links to its own status item (jobAppStatus);
        # JobApplicationStatus cannot be grouped by the requisition's
        # statusSetId, so the stage summary is built from the applications.
        stage_apps = await _query_all(
            "JobApplication",
            filter=f"jobReqId eq {req_id}",
            select="applicationId,status,jobAppStatus/appStatusId,jobAppStatus/appStatusName",
            expand="jobAppStatus",
            limit=2000,
        )
        pipeline: dict[str, int] = {}
        for app in stage_apps:
            stage = next(
                (x.get("appStatusName") for x in _nav(app.get("jobAppStatus"))),
                app.get("status") or "(unknown)",
            )
            pipeline[stage] = pipeline.get(stage, 0) + 1

        descriptions = [
            {
                "locale": loc.get("locale"),
                "job_title": loc.get("jobTitle"),
                "external_title": loc.get("externalTitle"),
                "internal_description": _html_to_text(loc.get("jobDescription")),
                "external_description": _html_to_text(loc.get("externalJobDescription")),
            }
            for loc in sorted(
                locales,
                key=lambda l: 0 if l.get("locale") == locale else 1,
            )
        ]

        role_names = {
            "O": "originator", "Q": "admin_owner", "R": "recruiter",
            "T": "recruiter_team", "S": "sourcer", "U": "sourcer_team",
            "G": "hiring_manager", "W": "hiring_manager_team",
            "V": "approver", "C": "coordinator",
        }

        return _finalize({
            "requisition": {
                k: v for k, v in req.items()
                if not k.startswith(("instr", "restore"))
            },
            "job_descriptions": descriptions,
            "hiring_team": [
                {**op, "role": role_names.get(op.get("operatorRole"), op.get("operatorRole"))}
                for op in operators
            ],
            "applicants": len(stage_apps),
            "pipeline_by_stage": pipeline,
            "screening_questions": questions,
            "notes": (
                []
                if questions
                else ["No screening question definitions returned; "
                      "question text and expected answers are still available "
                      "on each application (get_screening_candidates)."]
            ),
        })

    raise ToolError("Invalid action. Choose list or get.")


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_screening_candidates(
    job_req_id: str,
    include_background: bool = True,
    include_answers: bool = True,
    active_only: bool = False,
    top: int = 50,
    skip: int = 0,
) -> dict:
    """Get every applicant for a requisition with what's needed to screen
    and rank them: prescreening answers (with expected answers and a
    rule-based pre-score), education, work history, test results if any,
    and existing recruiter comments.

    Protected characteristics (gender, ethnicity, age, disability,
    veteran status) are never returned.

    Args:
        job_req_id: Requisition ID.
        include_background: Add education and work history per candidate.
        include_answers: Include each prescreening answer.
        active_only: Skip withdrawn, rejected and hired applications.
        top: Maximum applications.
        skip: Pagination offset.
    """

    req_id = _int_id(job_req_id, "job_req_id")

    apps, more = await _query(
        "JobApplication",
        filter=f"jobReqId eq {req_id}",
        select=(
            _APP_FIELDS
            + ",jobApplicationQuestionResponse,jobApplicationComments"
            + ",jobApplicationAssessmentOrder"
            + ",jobAppStatus/appStatusId,jobAppStatus/appStatusName"
        ),
        expand=(
            "jobApplicationQuestionResponse,jobApplicationComments,"
            "jobApplicationAssessmentOrder,jobAppStatus"
        ),
        top=top,
        skip=skip,
    )

    if active_only:
        inactive = ("withdraw", "reject", "hired", "auto-disqualified", "deleted")
        apps = [
            a for a in apps
            if not any(word in (a.get("status") or "").lower() for word in inactive)
        ]

    backgrounds: dict[str, dict] = {}

    if include_background and apps:
        ids = sorted({str(a["candidateId"]) for a in apps if a.get("candidateId")})
        chunks = [ids[i:i + 15] for i in range(0, len(ids), 15)]
        pages = await asyncio.gather(*[
            _raw(
                "Candidate",
                filter=" or ".join(f"candidateId eq {_int_id(c, 'candidateId')}" for c in chunk),
                select=(
                    _CANDIDATE_FIELDS
                    + ",education,outsideWorkExperience,insideWorkExperience"
                    + ",resume/attachmentId,resume/fileName,resume/fileExtension"
                ),
                expand="education,outsideWorkExperience,insideWorkExperience,resume",
                top=len(chunk),
            )
            for chunk in chunks
        ])
        for page in pages:
            for cand in page:
                backgrounds[str(cand.get("candidateId"))] = cand

    candidates = []

    for app in apps:

        answers = _nav(app.get("jobApplicationQuestionResponse"))
        scored = [(_score_answer(a), a) for a in answers]
        scorable = [s for s, _ in scored if s is not None]
        matched = sum(1 for s in scorable if s)

        entry: dict[str, Any] = {
            "application_id": app.get("applicationId"),
            "candidate_id": app.get("candidateId"),
            "name": " ".join(filter(None, [app.get("firstName"), app.get("lastName")])),
            "application_status": app.get("status"),
            "pipeline_stage": next(
                (x.get("appStatusName") for x in _nav(app.get("jobAppStatus"))), None
            ),
            "current_title": app.get("currentTitle"),
            "location": ", ".join(filter(None, [app.get("city"), app.get("country")])) or None,
            "source": app.get("sourceLabel"),
            "former_employee": app.get("formerEmployee"),
            "available_from": app.get("dateAvail"),
            "prescreen": {
                "questions": len(answers),
                "scorable": len(scorable),
                "matched_expected": matched,
                "score_pct": round(100 * matched / len(scorable), 1) if scorable else None,
            },
            "recruiter_comments": [
                c.get("content") for c in _nav(app.get("jobApplicationComments"))
                if c.get("content")
            ],
            "assessment_orders": _nav(app.get("jobApplicationAssessmentOrder")),
        }

        if include_answers:
            entry["answers"] = [
                {
                    "order": a.get("order"),
                    "question": a.get("question"),
                    "answer": a.get("answer") or a.get("questionResponse"),
                    "expected": a.get("expectedAnswer"),
                    "type": a.get("type"),
                    "meets_expected": s,
                }
                for s, a in scored
            ]

        cand = backgrounds.get(str(app.get("candidateId")))
        if cand:
            resume = _nav(cand.get("resume"))
            entry["background"] = {
                "external_candidate": cand.get("externalCandidate"),
                "education": [
                    {k: e.get(k) for k in ("school", "degree", "major", "startDate", "endDate") if e.get(k)}
                    for e in _nav(cand.get("education"))
                ],
                "work_experience": [
                    {k: w.get(k) for k in ("employer", "startTitle", "startDate", "endDate") if w.get(k)}
                    for w in _nav(cand.get("outsideWorkExperience"))
                ],
                "internal_experience": [
                    {k: w.get(k) for k in ("title", "department", "startDate", "endDate") if w.get(k)}
                    for w in _nav(cand.get("insideWorkExperience"))
                ],
                "resume_file": resume[0].get("fileName") if resume else None,
            }

        candidates.append(entry)

    candidates.sort(
        key=lambda c: (c["prescreen"]["score_pct"] is not None, c["prescreen"]["score_pct"] or 0),
        reverse=True,
    )

    output: dict[str, Any] = {
        "job_req_id": str(req_id),
        "count": len(candidates),
        "candidates": candidates,
        "notes": _SCREENING_NOTES,
    }
    if more:
        output["has_more"] = True
        output["next_skip"] = skip + top

    return _finalize(output)


def _extract_document_text(b64: str, extension: str | None) -> str | None:

    import base64
    import io
    import zipfile

    try:
        blob = base64.b64decode(b64)
    except Exception:
        return None

    ext = (extension or "").lower().lstrip(".")

    if ext == "docx" or blob[:2] == b"PK":
        try:
            xml = zipfile.ZipFile(io.BytesIO(blob)).read("word/document.xml").decode("utf-8", "ignore")
            xml = re.sub(r"</w:p>", "\n", xml)
            return _html_to_text(xml, limit=15000)
        except Exception:
            return None

    if ext in ("txt", "text", "rtf"):
        return blob.decode("utf-8", "ignore")[:15000]

    return None


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_candidate_profile(
    candidate_id: str,
    include_applications: bool = True,
    include_resume_text: bool = False,
) -> dict:
    """Get one candidate's profile: contact basics, education, work
    history, applications, and optionally the resume text (DOCX/TXT).

    Args:
        candidate_id: Candidate ID.
        include_applications: List the jobs this candidate applied to.
        include_resume_text: Download the resume and extract text.
    """

    cid = _int_id(candidate_id, "candidate_id")

    tasks = [
        _raw(
            "Candidate",
            filter=f"candidateId eq {cid}",
            select=(
                _CANDIDATE_FIELDS
                + ",primaryEmail,cellPhone"
                + ",education,outsideWorkExperience,insideWorkExperience"
                + ",resume/attachmentId,resume/fileName,resume/fileExtension,resume/mimeType"
            ),
            expand="education,outsideWorkExperience,insideWorkExperience,resume",
            top=1,
        ),
    ]
    if include_applications:
        tasks.append(_raw(
            "JobApplication",
            filter=f"candidateId eq {cid}",
            select="applicationId,jobReqId,status,lastModifiedDateTime",
            top=MAX_TOP,
        ))

    results = await asyncio.gather(*tasks)
    rows = results[0]

    if not rows:
        raise ToolError(f"Candidate {cid} not found.")

    cand = rows[0]
    output: dict[str, Any] = {"candidate": cand}

    if include_applications:
        output["applications"] = results[1]

    if include_resume_text:
        resume = _nav(cand.get("resume"))
        if not resume:
            output["resume_text"] = None
            output["resume_note"] = "No resume attached."
        else:
            try:
                att, _ = await _query(
                    "Candidate",
                    filter=f"candidateId eq {cid}",
                    select="candidateId,resume/fileContent,resume/fileExtension",
                    expand="resume",
                    top=1,
                )
                content = _nav(att[0].get("resume"))[0] if att else {}
                text = _extract_document_text(
                    content.get("fileContent") or "",
                    content.get("fileExtension"),
                )
                output["resume_text"] = text
                if text is None:
                    output["resume_note"] = "Resume format not supported for text extraction."
            except ToolError as exc:
                output["resume_text"] = None
                output["resume_note"] = f"Resume could not be downloaded: {exc}"

    return _finalize(output)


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
        },
        "by_department": sorted(
            dept_stats.values(), key=lambda s: -s["positions"]
        )[:30],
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
    responsibilities, education and interview questions.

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
            "jobResponsibilityContents,educationDegreeContents,"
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
            "skills": items("skillContents", ("competency", "proLevel_localized", "skillRequirementLevel", "order")),
            "responsibilities": items("jobResponsibilityContents", ("entity", "order")),
            "education": items("educationDegreeContents", ("entity", "order")),
            "interview_questions": items("interviewQuestionContents", ("entity", "order")),
            "notes": [
                "Competency entries are IDs; the competency library "
                "(CompetencyEntity) returns errors in the sandbox, so names "
                "cannot be resolved there.",
            ],
        })

    raise ToolError("Invalid action. Choose search or get.")


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True})
async def get_job_architecture(
    family_code: str | None = None,
    include_skills_library: bool = False,
    top: int = 100,
) -> dict:
    """Get the job architecture: job families, the roles in each family,
    and optionally the skills library.

    Args:
        family_code: Only roles in this family.
        include_skills_library: Also return the skills library.
        top: Maximum roles/skills.
    """

    role_filter = f"family eq {_quote(family_code)}" if family_code else None

    tasks = [
        _raw("FamilyEntity", select="externalCode,name_defaultValue,name_localized,status", top=MAX_TOP),
        _raw(
            "RoleEntity",
            filter=role_filter,
            select="externalCode,name_defaultValue,name_localized,family,subFamily,status",
            top=top,
        ),
    ]
    if include_skills_library:
        tasks.append(_raw(
            "SkillEntity",
            select="externalCode,name_localized,category_localized,group_localized,status",
            top=top,
        ))

    results = await asyncio.gather(*tasks)
    families, roles = results[0], results[1]

    roles_by_family: dict[str, list] = {}
    for r in roles:
        roles_by_family.setdefault(r.get("family") or "(none)", []).append({
            "code": r.get("externalCode"),
            "name": r.get("name_localized") or r.get("name_defaultValue"),
            "sub_family": r.get("subFamily"),
            "status": r.get("status"),
        })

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
        output["skills_library"] = results[2]

    return _finalize(output)


# ============================================================
# HEALTH CHECK
# ============================================================

@mcp.custom_route("/health", methods=["GET"])
async def health(request: Request) -> JSONResponse:

    return JSONResponse({
        "status": "ok",
        "server": "SAP SuccessFactors MCP",
        "tools": len(await mcp.list_tools()),
    })


# ============================================================
# CLEANUP
# ============================================================

async def _close_clients() -> None:

    global _foundation_client, _ec_client

    if _foundation_client is not None:
        await _foundation_client.aclose()
        _foundation_client = None

    if _ec_client is not None:
        await _ec_client.aclose()
        _ec_client = None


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
