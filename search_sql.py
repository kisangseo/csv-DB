import re
from typing import List, Optional, Tuple


ADDRESS_TOKEN_ALTERNATIVES = {
    "street": ("street", "st"), "st": ("street", "st"),
    "avenue": ("avenue", "ave"), "ave": ("avenue", "ave"),
    "road": ("road", "rd"), "rd": ("road", "rd"),
    "boulevard": ("boulevard", "blvd"), "blvd": ("boulevard", "blvd"),
    "drive": ("drive", "dr"), "dr": ("drive", "dr"),
    "lane": ("lane", "ln"), "ln": ("lane", "ln"),
    "court": ("court", "ct"), "ct": ("court", "ct"),
    "place": ("place", "pl"), "pl": ("place", "pl"),
    "parkway": ("parkway", "pkwy"), "pkwy": ("parkway", "pkwy"),
    "highway": ("highway", "hwy"), "hwy": ("highway", "hwy"),
    "apartment": ("apartment", "apt", "unit"),
    "apt": ("apartment", "apt", "unit"),
    "unit": ("apartment", "apt", "unit"),
}


def address_search_tokens(value):
    return [token.lower() for token in re.findall(r"[A-Za-z0-9]+", str(value or ""))]


def name_search_tokens(value):
    return [token.lower() for token in re.findall(r"[A-Za-z0-9']+", str(value or ""))]


def _build_filters_sql(
    name_query: str,
    case_number: Optional[str] = None,
    dob: Optional[str] = None,
    sex: Optional[str] = None,
    race: Optional[str] = None,
    date_start: Optional[str] = None,
    date_end: Optional[str] = None,
    issuing_county: Optional[str] = None,
    last_x_days: Optional[str] = None,
    sid: Optional[str] = None,
    court_doc_types: Optional[List[str]] = None,
    admin_status_values: Optional[List[str]] = None,
    departments: Optional[List[str]] = None,
    address_query: Optional[str] = None,
) -> Tuple[str, List[object]]:
    name_tokens = name_search_tokens(name_query)
    where_clauses = ["1=1"]
    params: List[object] = []

    for token in name_tokens:
        where_clauses.append(
            """
            (
                full_name LIKE ?
                OR tenant_defendant_or_respondent LIKE ?
                OR resp_name LIKE ?
                OR petitioner_name LIKE ?
                OR petitioner_or_plaintiff_name LIKE ?
                OR served_by LIKE ?
                OR serving_or_attempting_deputy LIKE ?
                OR member_reporting LIKE ?
                OR return_deputy LIKE ?
            )
            """.strip()
        )
        like_token = f"%{token}%"
        params.extend([like_token] * 9)

    if case_number:
        normalized_case_number = "".join(
            ch for ch in str(case_number) if ch not in {"/", " ", "-"}
        )
        where_clauses.append(
            "REPLACE(REPLACE(REPLACE(case_number, '/', ''), ' ', ''), '-', '') LIKE ?"
        )
        params.append(f"%{normalized_case_number}%")

    if date_start and date_end:
        where_clauses.append(
            """
            COALESCE(issue_date, intake_date)
                BETWEEN CAST(? AS date) AND CAST(? AS date)
            """.strip()
        )
        params.extend([date_start, date_end])

    if sex:
        normalized_sex = sex.strip().lower()
        if normalized_sex == "male":
            where_clauses.append("LOWER(sex) IN (?, ?)")
            params.extend(["male", "m"])
        elif normalized_sex == "female":
            where_clauses.append("LOWER(sex) IN (?, ?)")
            params.extend(["female", "f"])
        else:
            where_clauses.append("LOWER(sex) = ?")
            params.append(normalized_sex)

    if last_x_days:
        where_clauses.append(
            """
            (
                issue_date IS NOT NULL
                OR intake_date IS NOT NULL
            )
            """.strip()
        )
        where_clauses.append(
            "COALESCE(issue_date, intake_date) >= DATEADD(day, -?, CAST(GETDATE() AS date))"
        )
        params.append(int(last_x_days))

    if race:
        where_clauses.append("LOWER(race) = ?")
        params.append(race.lower())

    if issuing_county:
        where_clauses.append(
            """
            issuing_county IS NOT NULL
            AND LTRIM(RTRIM(issuing_county)) != ''
            AND LOWER(issuing_county) LIKE ?
            """.strip()
        )
        params.append(f"%{issuing_county.lower()}%")

    if sid:
        where_clauses.append("sid = ?")
        params.append(str(sid))

    if dob:
        where_clauses.append("date_of_birth = CAST(? AS date)")
        params.append(dob)

    if admin_status_values:
        normalized_admin_statuses = []
        seen_admin_statuses = set()
        for value in admin_status_values:
            text = str(value or "").strip().lower()
            if not text or text in seen_admin_statuses:
                continue
            seen_admin_statuses.add(text)
            normalized_admin_statuses.append(text)
        if normalized_admin_statuses:
            placeholders = ", ".join("?" for _ in normalized_admin_statuses)
            where_clauses.append(
                f"""
                (
                    (
                        department = 'BCSO_ACTIVE_WARRANTS'
                        AND LOWER(LTRIM(RTRIM(COALESCE(warrant_status, '')))) IN ({placeholders})
                    )
                    OR
                    (
                        LOWER(LTRIM(RTRIM(COALESCE(department, '')))) = 'civil papers'
                        AND LOWER(LTRIM(RTRIM(COALESCE(administrative_status, disposition, service_disp, '')))) IN ({placeholders})
                    )
                )
                """.strip()
            )
            params.extend(normalized_admin_statuses)
            params.extend(normalized_admin_statuses)

    if court_doc_types:
        normalized_values = []
        seen = set()
        for value in court_doc_types:
            text = str(value or "").strip().lower()
            if not text or text in seen:
                continue
            seen.add(text)
            normalized_values.append(text)
        if normalized_values:
            placeholders = ", ".join("?" for _ in normalized_values)
            where_clauses.append(
                f"LOWER(LTRIM(RTRIM(court_document_type))) IN ({placeholders})"
            )
            params.extend(normalized_values)

    if departments:
        normalized_departments = []
        seen_departments = set()
        for value in departments:
            text = str(value or "").strip().lower()
            if not text or text in seen_departments:
                continue
            seen_departments.add(text)
            normalized_departments.append(text)
        if normalized_departments:
            placeholders = ", ".join("?" for _ in normalized_departments)
            where_clauses.append(
                f"LOWER(LTRIM(RTRIM(COALESCE(department, '')))) IN ({placeholders})"
            )
            params.extend(normalized_departments)

    address_tokens = address_search_tokens(address_query)
    if address_tokens:
        address_haystack = """
            LOWER(CONCAT_WS(' ',
                COALESCE(address, tenant_defendant_or_respondent_address, doc_address, location_of_prior_attempt, ''),
                COALESCE(apt, unit, apartment_unit_or_secondary_address, ''),
                COALESCE(city, ''), COALESCE(state, ''), COALESCE(postal_code, '')
            ))
        """.strip()
        for token in address_tokens:
            alternatives = ADDRESS_TOKEN_ALTERNATIVES.get(token, (token,))
            token_clauses = " OR ".join(f"{address_haystack} LIKE ?" for _ in alternatives)
            where_clauses.append(f"({token_clauses})")
            params.extend(f"%{alternative}%" for alternative in alternatives)

    return "\n    AND ".join(where_clauses), params


def build_search_sql(
    select_sql: str,
    from_sql: str,
    name_query: str,
    case_number: Optional[str] = None,
    dob: Optional[str] = None,
    sex: Optional[str] = None,
    race: Optional[str] = None,
    date_start: Optional[str] = None,
    date_end: Optional[str] = None,
    issuing_county: Optional[str] = None,
    last_x_days: Optional[str] = None,
    sid: Optional[str] = None,
    court_doc_types: Optional[List[str]] = None,
    admin_status_values: Optional[List[str]] = None,
    departments: Optional[List[str]] = None,
    address_query: Optional[str] = None,
    order_by: str = "created_at DESC",
    extra_where: Optional[List[str]] = None,
) -> Tuple[str, List[object]]:
    where_sql, params = _build_filters_sql(
        name_query=name_query,
        case_number=case_number,
        dob=dob,
        sex=sex,
        race=race,
        date_start=date_start,
        date_end=date_end,
        issuing_county=issuing_county,
        last_x_days=last_x_days,
        sid=sid,
        court_doc_types=court_doc_types,
        admin_status_values=admin_status_values,
        departments=departments,
        address_query=address_query,
    )

    if extra_where:
        where_sql = "\n    AND ".join([where_sql] + [clause for clause in extra_where if clause])

    sql = f"""
    SELECT
        {select_sql}
    FROM {from_sql}
    WHERE {where_sql}
    ORDER BY {order_by}
    """
    return sql, params


def search_by_name(conn, name_query, case_number=None, dob=None, sex=None, race=None, date_start=None, date_end=None, issuing_county=None, last_x_days=None, sid=None, court_doc_types=None, admin_status_values=None, departments=None, address_query=None, limit=100, timing=None):
    cursor = conn.cursor()

    cursor.execute("""
        SELECT COL_LENGTH('search.records', 'geocode_confidence'),
               COL_LENGTH('search.records', 'blob_name')
    """)
    confidence_length, blob_length = cursor.fetchone()
    has_geocode_confidence = confidence_length is not None
    geocode_confidence_select = "geocode_confidence AS geocode_confidence" if has_geocode_confidence else "CAST(NULL AS FLOAT) AS geocode_confidence"

    has_blob_name = blob_length is not None
    blob_name_select = "blob_name AS blob_name" if has_blob_name else "CAST(NULL AS NVARCHAR(512)) AS blob_name"

    select_sql = f"""
        record_id,
        COALESCE(full_name, tenant_defendant_or_respondent, resp_name) AS name,
        sid AS sid,
        CONVERT(char(10), date_of_birth, 23) AS date_of_birth,
        facility AS facility,
        case_number AS case_number,
        COALESCE(address, tenant_defendant_or_respondent_address, doc_address, location_of_prior_attempt) AS address,
        COALESCE(apt, unit, apartment_unit_or_secondary_address) AS apt,
        city AS city,
        postal_code AS postal_code,
        COALESCE(petitioner_name, petitioner_or_plaintiff_name) AS petitioner_name,
        global_id,
        globalid,
        parent_document,
        CONVERT(char(19), created_at, 126) AS created_at,
        COALESCE(served_by, serving_or_attempting_deputy, member_reporting, return_deputy) AS served_by,
        x AS x,
        y AS y,
        {geocode_confidence_select},
        state AS state,
        COALESCE(notes, notes_from_attempt) AS notes,
        warrant_type AS warrant_type,
        court_document_type,
        CONVERT(char(10), COALESCE(issue_date, court_issued_date), 23) AS issue_date,
        CONVERT(char(10), intake_date, 23) AS intake_date,
        CONVERT(char(16), CAST(date_time_attempted AS datetime2), 126) AS date_time_attempted_iso,
        CONVERT(char(16), CAST(date_time_served AS datetime2), 126) AS date_time_served_iso,
        CONVERT(char(10), prior_attempt_date, 23) AS prior_attempt_date,
        CONVERT(char(10), date_received, 23) AS date_received,
        CONVERT(char(10), COALESCE(issue_date, court_issued_date, intake_date, date_time_served, date_time_attempted, prior_attempt_date, date_received), 23) AS record_date,
        warrant_status AS warrant_status,
        COALESCE(disposition, administrative_status, service_disp) AS disposition,
        warrant_id_number,
        issuing_judge,
        sex AS sex,
        race AS race,
        issuing_county AS issuing_county,
        source_file,
        {blob_name_select},
        CASE
            WHEN source_file = 'AllActiveWarrants_0.csv'
                THEN 'Active Warrants'
            WHEN department = 'BCSO_ACTIVE_WARRANTS'
                THEN 'BCSO Active Warrants'
            ELSE department
        END AS department
    """

    sql, params = build_search_sql(
        select_sql=select_sql,
        from_sql="search.records",
        name_query=name_query,
        case_number=case_number,
        dob=dob,
        sex=sex,
        race=race,
        date_start=date_start,
        date_end=date_end,
        issuing_county=issuing_county,
        last_x_days=last_x_days,
        sid=sid,
        court_doc_types=court_doc_types,
        admin_status_values=admin_status_values,
        departments=departments,
        address_query=address_query,
    )

    if timing:
        timing("records_setup")
    cursor.execute(sql, params)
    if timing:
        timing("records_execute")

    columns = [col[0] for col in cursor.description]
    rows = cursor.fetchall()
    if timing:
        timing("records_fetch")
    if limit:
        rows = rows[:limit]

    records = [dict(zip(columns, row)) for row in rows]
    # Transfer each timestamp once. Preserve the date and display fields
    # consumed by Civil Papers grouping, editing and exports.
    for record in records:
        for field in ("date_time_attempted", "date_time_served"):
            value = record[field + "_iso"]
            record[field] = value[:10] if value else None
            display = None
            if value:
                hour = int(value[11:13])
                display = (
                    f"{value[5:7]}-{value[8:10]}-{value[:4]} "
                    f"{hour % 12 or 12:02d}:{value[14:16]} {'PM' if hour >= 12 else 'AM'}"
                )
            record[field + "_display"] = display
    return records


print("🔥 USING CAST DATE VERSION 🔥")
