"""Returns queue persistence, Cognito parsing, search, and audit helpers."""

from __future__ import annotations

import json
import re
import threading
from datetime import date, datetime
from html.parser import HTMLParser


RETURN_STATUS_VALUES = ("Signed", "Uploaded", "Hard Copy Returned", "Hold", "Pending")
MANUAL_RETURN_STATUSES = {"Uploaded", "Hard Copy Returned", "Hold", "Pending"}
_schema_lock = threading.Lock()
_schema_ready = False


class ReturnProcessingConflict(Exception):
    """Raised when another user holds an unexpired Returns processing lock."""

    def __init__(self, processing_by, processing_started_at, processing_expires_at):
        super().__init__("Record already being processed.")
        self.processing_by = processing_by
        self.processing_started_at = processing_started_at
        self.processing_expires_at = processing_expires_at

    def as_dict(self):
        def serialize(value):
            return value.isoformat() if hasattr(value, "isoformat") else value

        return {
            "error": "Record already being processed.",
            "lock_conflict": True,
            "processing_by": self.processing_by,
            "processing_started_at": serialize(self.processing_started_at),
            "processing_expires_at": serialize(self.processing_expires_at),
        }


RETURN_FIELDS = (
    "cognito_entry_number",
    "case_number",
    "submitted_at",
    "document_type",
    "date_issued",
    "type_of_rfs",
    "type_of_child_support",
    "child_support_show_cause_type",
    "petitioner_name",
    "respondent_name",
    "service_address",
    "service_unit",
    "attempt_date",
    "service_disposition",
    "method_of_service",
    "prior_attempt_date",
    "prior_attempt_location",
    "adult_served_name",
    "relationship_to_respondent",
    "reason_for_non_est",
    "attempt_notes",
    "parent_document_id",
    "unit_id",
    "return_deputy",
    "return_rank",
    "return_email",
    "method_to_confirm_id_age",
    "signature_value",
    "signature_status",
    "date_signed",
    "member_reporting",
    "return_sequence",
    "date_received",
    "intake_date",
    "court_issue_date",
    "court",
    "bcso_status",
    "reason_for_hold",
    "mdec_status",
    "blob_container",
    "blob_name",
    "original_filename",
    "content_type",
    "source_email_message_id",
    "source_email_attachment_id",
    "source_email_subject",
    "source_email_received_at",
    "source_payload_json",
)


LABEL_TO_FIELD = {
    "#": "cognito_entry_number",
    "entry": "cognito_entry_number",
    "entry number": "cognito_entry_number",
    "baltimore city sheriffs office retu id": "cognito_entry_number",
    "document": "case_number",
    "case number": "case_number",
    "date submitted": "submitted_at",
    "entry date submitted": "submitted_at",
    "type": "document_type",
    "date issued": "date_issued",
    "type of rfs": "type_of_rfs",
    "type of child support": "type_of_child_support",
    "child support show cause type": "child_support_show_cause_type",
    "petitioner": "petitioner_name",
    "resp name": "respondent_name",
    "respondent": "respondent_name",
    "address": "service_address",
    "unit": "service_unit",
    "date attempted": "attempt_date",
    "service disp": "service_disposition",
    "service disposition": "service_disposition",
    "method of service": "method_of_service",
    "prior attempt date": "prior_attempt_date",
    "location of prior attempt": "prior_attempt_location",
    "name of adult": "adult_served_name",
    "relationship to respondent": "relationship_to_respondent",
    "reason for non est": "reason_for_non_est",
    "notes from attempt": "attempt_notes",
    "parent document": "parent_document_id",
    "unit id": "unit_id",
    "return deputy": "return_deputy",
    "return rank": "return_rank",
    "return email": "return_email",
    "method to confirm id and age": "method_to_confirm_id_age",
    "signature": "signature_value",
    "date signed": "date_signed",
    "member reporting": "member_reporting",
    "return sequence": "return_sequence",
    "date received": "date_received",
    "intake date": "intake_date",
    "court issue date": "court_issue_date",
    "court": "court",
    "status": "source_status",
}


DATE_FIELDS = {
    "date_issued",
    "attempt_date",
    "prior_attempt_date",
    "date_signed",
    "date_received",
    "intake_date",
    "court_issue_date",
}
DATETIME_FIELDS = {"submitted_at", "source_email_received_at"}


def clean_value(value):
    if value is None:
        return None
    if isinstance(value, float) and value != value:
        return None
    if isinstance(value, (datetime, date)):
        return value
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text or None


def normalize_label(value):
    text = str(value or "").strip().rstrip(":")
    # Newer Cognito XLSX exports use compact field names such as RespName,
    # DateAttempted, ServiceDisp, and Entry_DateSubmitted.
    text = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", text)
    text = re.sub(r"[_\-]+", " ", text)
    text = re.sub(r"\s+", " ", text).strip().lower()
    return text


def normalize_service_disposition(value):
    text = clean_value(value)
    if not text:
        return None
    compact = re.sub(r"[^a-z]", "", text.lower())
    if compact in {"nonest", "nonexistent", "notserved", "unserved"}:
        return "Non Est"
    if "served" in text.lower() and "not served" not in text.lower():
        return "Served"
    return text


def signature_is_captured(value):
    text = str(value or "").strip().lower()
    return text in {"captured", "signed", "yes", "true"} or bool(text and text not in {"no", "false", "none", "blank"})


def is_hard_copy_return(payload):
    """Apply the exact Cognito Hard Copy Returns filter to one return."""
    signature_filled = signature_is_captured(payload.get("signature_value")) or bool(
        clean_value(payload.get("date_signed"))
    )
    if not signature_filled:
        return False

    case_number = re.sub(r"\s+", "", str(payload.get("case_number") or "")).upper()
    document_type = normalize_label(payload.get("document_type"))
    child_support_type_filled = bool(clean_value(payload.get("type_of_child_support")))

    return bool(
        (document_type == "jv juvenile" and case_number.startswith("C-24"))
        or (child_support_type_filled and case_number.startswith("C-24-CV"))
        or case_number.startswith("C-24-CR")
        or case_number.startswith("24-P")
        or case_number.startswith("24-D")
        or case_number.startswith("C-24-JV")
        or case_number.startswith("C-24-FM")
    )


def allowed_return_statuses(payload):
    if is_hard_copy_return(payload):
        return ("Signed", "Hard Copy Returned", "Hold", "Pending")
    return ("Signed", "Uploaded", "Hold", "Pending")


def derived_signature_status(payload):
    # Returns reach this pipeline only after Cognito has generated the signed PDF.
    return "Signed"


def normalize_return_payload(payload):
    normalized = {field: clean_value(payload.get(field)) for field in RETURN_FIELDS}
    normalized["service_disposition"] = normalize_service_disposition(normalized.get("service_disposition"))
    normalized["signature_status"] = derived_signature_status(normalized)
    if not normalized.get("bcso_status") or normalized.get("bcso_status") == "Needs Signature":
        normalized["bcso_status"] = "Signed"
    return normalized


class _EntryDetailsParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.rows = []
        self._row = None
        self._cell = None

    def handle_starttag(self, tag, attrs):
        tag = tag.lower()
        if tag == "tr":
            self._row = []
        elif tag in {"td", "th"} and self._row is not None:
            self._cell = []
        elif tag == "br" and self._cell is not None:
            self._cell.append(" ")

    def handle_data(self, data):
        if self._cell is not None:
            self._cell.append(data)

    def handle_endtag(self, tag):
        tag = tag.lower()
        if tag in {"td", "th"} and self._cell is not None:
            value = clean_value("".join(self._cell)) or ""
            self._row.append(value)
            self._cell = None
        elif tag == "tr" and self._row is not None:
            if self._row:
                self.rows.append(self._row)
            self._row = None


def parse_cognito_entry_details(body_content):
    parser = _EntryDetailsParser()
    parser.feed(str(body_content or ""))
    payload = {}
    for row in parser.rows:
        cells = [clean_value(cell) for cell in row if clean_value(cell)]
        if len(cells) < 2:
            continue
        field = LABEL_TO_FIELD.get(normalize_label(cells[0]))
        if field:
            payload[field] = cells[1]
    return payload


def payload_from_export_row(row):
    payload = {}
    for label, value in dict(row).items():
        field = LABEL_TO_FIELD.get(normalize_label(label))
        if field:
            payload[field] = value
    return normalize_return_payload(payload)


def ensure_returns_tables(conn):
    global _schema_ready
    if _schema_ready:
        return
    with _schema_lock:
        if _schema_ready:
            return
        _ensure_returns_tables(conn)
        _schema_ready = True


def _ensure_returns_tables(conn):
    cur = conn.cursor()
    cur.execute(
        """
        IF OBJECT_ID('search.Returns', 'U') IS NULL AND OBJECT_ID('search.mdec_returns', 'U') IS NOT NULL
            EXEC sp_rename 'search.mdec_returns', 'Returns'

        IF OBJECT_ID('search.Returns', 'U') IS NULL
        BEGIN
            CREATE TABLE search.Returns (
                mdec_return_id INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
                cognito_entry_number NVARCHAR(100) NULL,
                case_number NVARCHAR(150) NOT NULL,
                submitted_at DATETIME2 NULL,
                document_type NVARCHAR(500) NULL,
                date_issued DATE NULL,
                type_of_rfs NVARCHAR(500) NULL,
                type_of_child_support NVARCHAR(500) NULL,
                child_support_show_cause_type NVARCHAR(500) NULL,
                petitioner_name NVARCHAR(500) NULL,
                respondent_name NVARCHAR(500) NULL,
                service_address NVARCHAR(1000) NULL,
                service_unit NVARCHAR(255) NULL,
                attempt_date DATE NULL,
                service_disposition NVARCHAR(50) NULL,
                method_of_service NVARCHAR(500) NULL,
                prior_attempt_date DATE NULL,
                prior_attempt_location NVARCHAR(1000) NULL,
                adult_served_name NVARCHAR(500) NULL,
                relationship_to_respondent NVARCHAR(500) NULL,
                reason_for_non_est NVARCHAR(1000) NULL,
                attempt_notes NVARCHAR(MAX) NULL,
                parent_document_id NVARCHAR(500) NULL,
                unit_id NVARCHAR(100) NULL,
                return_deputy NVARCHAR(500) NULL,
                return_rank NVARCHAR(255) NULL,
                return_email NVARCHAR(320) NULL,
                method_to_confirm_id_age NVARCHAR(1000) NULL,
                signature_value NVARCHAR(100) NULL,
                signature_status NVARCHAR(50) NOT NULL DEFAULT ('Signed'),
                date_signed DATE NULL,
                member_reporting NVARCHAR(500) NULL,
                return_sequence NVARCHAR(100) NULL,
                date_received DATE NULL,
                intake_date DATE NULL,
                court_issue_date DATE NULL,
                court NVARCHAR(255) NULL,
                bcso_status NVARCHAR(50) NOT NULL DEFAULT ('Signed'),
                reason_for_hold NVARCHAR(1000) NULL,
                mdec_status NVARCHAR(50) NULL,
                blob_container NVARCHAR(255) NULL,
                blob_name NVARCHAR(1000) NULL,
                original_filename NVARCHAR(500) NULL,
                content_type NVARCHAR(255) NULL,
                source_email_message_id NVARCHAR(1000) NULL,
                source_email_attachment_id NVARCHAR(1000) NULL,
                source_email_subject NVARCHAR(1000) NULL,
                source_email_received_at DATETIME2 NULL,
                source_payload_json NVARCHAR(MAX) NULL,
                ingestion_status NVARCHAR(50) NOT NULL DEFAULT ('processed'),
                ingestion_error NVARCHAR(MAX) NULL,
                processing_by NVARCHAR(320) NULL,
                processing_started_at DATETIME2 NULL,
                processing_expires_at DATETIME2 NULL,
                is_active BIT NOT NULL DEFAULT (1),
                created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
                updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
        END
        """
    )

    required_columns = {
        "cognito_entry_number": "NVARCHAR(100) NULL",
        "case_number": "NVARCHAR(150) NULL",
        "submitted_at": "DATETIME2 NULL",
        "document_type": "NVARCHAR(500) NULL",
        "date_issued": "DATE NULL",
        "type_of_rfs": "NVARCHAR(500) NULL",
        "type_of_child_support": "NVARCHAR(500) NULL",
        "child_support_show_cause_type": "NVARCHAR(500) NULL",
        "petitioner_name": "NVARCHAR(500) NULL",
        "respondent_name": "NVARCHAR(500) NULL",
        "service_disposition": "NVARCHAR(50) NULL",
        "service_address": "NVARCHAR(1000) NULL",
        "service_unit": "NVARCHAR(255) NULL",
        "attempt_date": "DATE NULL",
        "method_of_service": "NVARCHAR(500) NULL",
        "prior_attempt_date": "DATE NULL",
        "prior_attempt_location": "NVARCHAR(1000) NULL",
        "adult_served_name": "NVARCHAR(500) NULL",
        "relationship_to_respondent": "NVARCHAR(500) NULL",
        "reason_for_non_est": "NVARCHAR(1000) NULL",
        "attempt_notes": "NVARCHAR(MAX) NULL",
        "parent_document_id": "NVARCHAR(500) NULL",
        "unit_id": "NVARCHAR(100) NULL",
        "return_deputy": "NVARCHAR(500) NULL",
        "return_rank": "NVARCHAR(255) NULL",
        "return_email": "NVARCHAR(320) NULL",
        "method_to_confirm_id_age": "NVARCHAR(1000) NULL",
        "signature_value": "NVARCHAR(100) NULL",
        "signature_status": "NVARCHAR(50) NULL",
        "date_signed": "DATE NULL",
        "member_reporting": "NVARCHAR(500) NULL",
        "return_sequence": "NVARCHAR(100) NULL",
        "date_received": "DATE NULL",
        "intake_date": "DATE NULL",
        "court_issue_date": "DATE NULL",
        "court": "NVARCHAR(255) NULL",
        "bcso_status": "NVARCHAR(50) NULL",
        "reason_for_hold": "NVARCHAR(1000) NULL",
        "mdec_status": "NVARCHAR(50) NULL",
        "blob_container": "NVARCHAR(255) NULL",
        "blob_name": "NVARCHAR(1000) NULL",
        "original_filename": "NVARCHAR(500) NULL",
        "content_type": "NVARCHAR(255) NULL",
        "source_email_message_id": "NVARCHAR(1000) NULL",
        "source_email_attachment_id": "NVARCHAR(1000) NULL",
        "source_email_subject": "NVARCHAR(1000) NULL",
        "source_email_received_at": "DATETIME2 NULL",
        "source_payload_json": "NVARCHAR(MAX) NULL",
        "ingestion_status": "NVARCHAR(50) NULL",
        "ingestion_error": "NVARCHAR(MAX) NULL",
        "processing_by": "NVARCHAR(320) NULL",
        "processing_started_at": "DATETIME2 NULL",
        "processing_expires_at": "DATETIME2 NULL",
        "is_active": "BIT NULL",
        "created_at": "DATETIME2 NULL",
        "updated_at": "DATETIME2 NULL",
    }
    # One metadata round trip on an initialized database. Keep the guarded
    # ALTER for missing columns in case another worker adds one concurrently.
    checks = ", ".join(f"COL_LENGTH('search.Returns', '{name}')" for name in required_columns)
    cur.execute(f"SELECT {checks}")
    lengths = cur.fetchone()
    for (column, definition), length in zip(required_columns.items(), lengths):
        if length is not None:
            continue
        cur.execute(
            f"IF COL_LENGTH('search.Returns', '{column}') IS NULL "
            f"ALTER TABLE search.Returns ADD [{column}] {definition}"
        )

    cur.execute(
        "UPDATE search.Returns SET bcso_status = 'Uploaded' WHERE bcso_status = 'Uploaded to MDEC'"
    )
    cur.execute(
        "UPDATE search.Returns SET signature_status = 'Signed' WHERE signature_status IS NULL OR signature_status = 'Needs Signature'"
    )
    cur.execute(
        "UPDATE search.Returns SET bcso_status = 'Signed' WHERE bcso_status IS NULL OR bcso_status = 'Needs Signature'"
    )
    cur.execute(
        """
        IF OBJECT_ID('search.mdec_return_activity_log', 'U') IS NULL
        BEGIN
            CREATE TABLE search.mdec_return_activity_log (
                activity_id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
                mdec_return_id INT NOT NULL,
                activity_type NVARCHAR(100) NOT NULL,
                old_value NVARCHAR(1000) NULL,
                new_value NVARCHAR(1000) NULL,
                activity_summary NVARCHAR(2000) NOT NULL,
                actor_email NVARCHAR(320) NULL,
                created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
        END
        IF NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = 'IX_mdec_return_activity_log_return_created'
              AND object_id = OBJECT_ID('search.mdec_return_activity_log')
        )
        CREATE INDEX IX_mdec_return_activity_log_return_created
            ON search.mdec_return_activity_log(mdec_return_id, created_at DESC)
        """
    )
    cur.execute(
        """
        IF NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = 'IX_mdec_returns_search'
              AND object_id = OBJECT_ID('search.Returns')
        )
        CREATE INDEX IX_mdec_returns_search
            ON search.Returns(case_number, respondent_name, attempt_date)
        """
    )
    conn.commit()


def log_return_activity(cur, return_id, activity_type, summary, actor_email, old_value=None, new_value=None):
    cur.execute(
        """
        INSERT INTO search.mdec_return_activity_log (
            mdec_return_id, activity_type, old_value, new_value, activity_summary, actor_email
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        int(return_id), activity_type, clean_value(old_value), clean_value(new_value), summary, actor_email,
    )


def _find_existing_return(cur, payload):
    entry_number = clean_value(payload.get("cognito_entry_number"))
    if entry_number:
        cur.execute(
            "SELECT TOP 1 mdec_return_id, bcso_status FROM search.Returns WHERE cognito_entry_number = ? ORDER BY mdec_return_id DESC",
            entry_number,
        )
        row = cur.fetchone()
        if row:
            return int(row[0]), clean_value(row[1])

    message_id = clean_value(payload.get("source_email_message_id"))
    attachment_id = clean_value(payload.get("source_email_attachment_id"))
    if message_id and attachment_id:
        cur.execute(
            """
            SELECT TOP 1 mdec_return_id, bcso_status
            FROM search.Returns
            WHERE source_email_message_id = ? AND source_email_attachment_id = ?
            ORDER BY mdec_return_id DESC
            """,
            message_id, attachment_id,
        )
        row = cur.fetchone()
        if row:
            return int(row[0]), clean_value(row[1])

    # Initial imports performed before compact Cognito headers were supported
    # did not retain the Cognito entry number. The original PDF filename and
    # case number remain stable, so use them to repair those rows in place.
    original_filename = clean_value(payload.get("original_filename"))
    case_number = clean_value(payload.get("case_number"))
    if original_filename and case_number:
        cur.execute(
            """
            SELECT TOP 1 mdec_return_id, bcso_status
            FROM search.Returns
            WHERE LOWER(LTRIM(RTRIM(COALESCE(original_filename, '')))) =
                  LOWER(LTRIM(RTRIM(?)))
              AND UPPER(REPLACE(REPLACE(COALESCE(case_number, ''), '-', ''), ' ', '')) =
                  UPPER(REPLACE(REPLACE(?, '-', ''), ' ', ''))
            ORDER BY updated_at DESC, mdec_return_id DESC
            """,
            original_filename, case_number,
        )
        row = cur.fetchone()
        if row:
            return int(row[0]), clean_value(row[1])

    respondent = clean_value(payload.get("respondent_name"))
    attempt_date = clean_value(payload.get("attempt_date"))
    if case_number:
        cur.execute(
            """
            SELECT TOP 1 mdec_return_id, bcso_status
            FROM search.Returns
            WHERE UPPER(REPLACE(REPLACE(COALESCE(case_number, ''), '-', ''), ' ', '')) =
                  UPPER(REPLACE(REPLACE(?, '-', ''), ' ', ''))
              AND LOWER(LTRIM(RTRIM(COALESCE(respondent_name, '')))) = LOWER(LTRIM(RTRIM(COALESCE(?, ''))))
              AND (CAST(attempt_date AS date) = CAST(? AS date) OR (attempt_date IS NULL AND ? IS NULL))
            ORDER BY updated_at DESC, mdec_return_id DESC
            """,
            case_number, respondent or "", attempt_date, attempt_date,
        )
        row = cur.fetchone()
        if row:
            return int(row[0]), clean_value(row[1])
    return None, None


def upsert_return(conn, payload, actor_email="system:cognito-email"):
    ensure_returns_tables(conn)
    normalized = normalize_return_payload(payload)
    if not normalized.get("case_number"):
        raise ValueError("Return is missing a case number (Cognito Document field).")

    cur = conn.cursor()
    return_id, existing_status = _find_existing_return(cur, normalized)
    incoming_status = normalized.get("bcso_status") or normalized.get("signature_status")
    if existing_status in MANUAL_RETURN_STATUSES:
        normalized["bcso_status"] = existing_status
    elif existing_status == "Signed" and incoming_status == "Needs Signature":
        normalized["bcso_status"] = existing_status

    column_values = {field: normalized.get(field) for field in RETURN_FIELDS}
    column_values["source_payload_json"] = json.dumps(
        payload.get("source_payload_json") or payload,
        default=str,
        ensure_ascii=False,
    )

    if return_id:
        assignments = []
        params = []
        for field, value in column_values.items():
            if value is None:
                continue
            sql_value = value
            if field in DATE_FIELDS:
                assignments.append(f"[{field}] = TRY_CONVERT(date, ?)")
            elif field in DATETIME_FIELDS:
                assignments.append(f"[{field}] = TRY_CONVERT(datetime2, ?)")
            else:
                assignments.append(f"[{field}] = ?")
            params.append(sql_value)
        assignments.extend(["ingestion_status = 'processed'", "ingestion_error = NULL", "updated_at = SYSUTCDATETIME()"])
        params.append(return_id)
        cur.execute(
            f"UPDATE search.Returns SET {', '.join(assignments)} WHERE mdec_return_id = ?",
            *params,
        )
        new_status = normalized.get("bcso_status")
        if new_status and existing_status != new_status:
            log_return_activity(
                cur,
                return_id,
                "status_changed",
                f"Status changed from {existing_status or 'empty'} to {new_status}.",
                actor_email,
                existing_status,
                new_status,
            )
        if normalized.get("blob_name"):
            log_return_activity(cur, return_id, "pdf_updated", "Return PDF received and stored.", actor_email)
        conn.commit()
        return return_id, False

    fields = []
    placeholders = []
    values = []
    for field, value in column_values.items():
        if value is None:
            continue
        fields.append(f"[{field}]")
        if field in DATE_FIELDS:
            placeholders.append("TRY_CONVERT(date, ?)")
        elif field in DATETIME_FIELDS:
            placeholders.append("TRY_CONVERT(datetime2, ?)")
        else:
            placeholders.append("?")
        values.append(value)
    cur.execute(
        f"""
        INSERT INTO search.Returns ({', '.join(fields)})
        OUTPUT INSERTED.mdec_return_id
        VALUES ({', '.join(placeholders)})
        """,
        *values,
    )
    return_id = int(cur.fetchone()[0])
    log_return_activity(
        cur,
        return_id,
        "created",
        f"Return created with status {normalized.get('bcso_status')}.",
        actor_email,
        None,
        normalized.get("bcso_status"),
    )
    if normalized.get("blob_name"):
        log_return_activity(cur, return_id, "pdf_stored", "Return PDF received and stored.", actor_email)
    conn.commit()
    return return_id, True


def _format_rows(cursor):
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def search_returns(conn, filters, exclude_uploaded=False, *, timing=None):
    ensure_returns_tables(conn)
    if timing:
        timing("returns_setup")
    clauses = ["is_active = 1"]
    params = []
    if exclude_uploaded:
        clauses.append("COALESCE(bcso_status, '') NOT IN ('Uploaded', 'Hard Copy Returned')")
    from search_sql import name_search_tokens
    for token in name_search_tokens(filters.get("query")):
        clauses.append(
            "LOWER(CONCAT(COALESCE(case_number, ''), ' ', COALESCE(respondent_name, ''), ' ', "
            "COALESCE(petitioner_name, ''), ' ', COALESCE(member_reporting, ''))) LIKE ?"
        )
        params.append(f"%{token}%")
    case_number = clean_value(filters.get("case_number"))
    if case_number:
        normalized_case_number = "".join(
            ch for ch in str(case_number) if ch not in {"/", " ", "-"}
        ).lower()
        clauses.append(
            "LOWER(REPLACE(REPLACE(REPLACE(COALESCE(case_number, ''), '/', ''), ' ', ''), '-', '')) LIKE ?"
        )
        params.append(f"%{normalized_case_number}%")
    from search_sql import ADDRESS_TOKEN_ALTERNATIVES, address_search_tokens
    for token in address_search_tokens(filters.get("address")):
        alternatives = ADDRESS_TOKEN_ALTERNATIVES.get(token, (token,))
        haystack = "LOWER(CONCAT_WS(' ', COALESCE(service_address, ''), COALESCE(service_unit, '')))"
        clauses.append("(" + " OR ".join(f"{haystack} LIKE ?" for _ in alternatives) + ")")
        params.extend(f"%{alternative}%" for alternative in alternatives)
    date_start = clean_value(filters.get("date_start"))
    date_end = clean_value(filters.get("date_end"))
    if date_start and date_end:
        clauses.append(
            "CAST(COALESCE(attempt_date, date_signed, submitted_at, intake_date, court_issue_date) AS date) BETWEEN CAST(? AS date) AND CAST(? AS date)"
        )
        params.extend([date_start, date_end])
    elif clean_value(filters.get("last_x_days")):
        clauses.append(
            "CAST(COALESCE(attempt_date, date_signed, submitted_at, intake_date, court_issue_date) AS date) >= DATEADD(day, -?, CAST(GETDATE() AS date))"
        )
        params.append(int(filters["last_x_days"]))

    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT
            mdec_return_id,
            cognito_entry_number,
            case_number,
            CONVERT(char(19), submitted_at, 126) AS submitted_at,
            document_type,
            CONVERT(char(10), date_issued, 23) AS date_issued,
            type_of_rfs,
            type_of_child_support,
            child_support_show_cause_type,
            petitioner_name,
            respondent_name,
            service_address,
            service_unit,
            CONVERT(char(10), attempt_date, 23) AS attempt_date,
            service_disposition,
            method_of_service,
            CONVERT(char(10), prior_attempt_date, 23) AS prior_attempt_date,
            prior_attempt_location,
            adult_served_name,
            relationship_to_respondent,
            reason_for_non_est,
            attempt_notes,
            parent_document_id,
            unit_id,
            return_deputy,
            return_rank,
            return_email,
            method_to_confirm_id_age,
            signature_value,
            signature_status,
            CONVERT(char(10), date_signed, 23) AS date_signed,
            member_reporting,
            return_sequence,
            CONVERT(char(10), date_received, 23) AS date_received,
            CONVERT(char(10), intake_date, 23) AS intake_date,
            CONVERT(char(10), court_issue_date, 23) AS court_issue_date,
            court,
            bcso_status,
            reason_for_hold,
            mdec_status,
            CASE WHEN blob_name IS NULL OR LTRIM(RTRIM(blob_name)) = '' THEN 0 ELSE 1 END AS has_pdf,
            processing_by,
            CONVERT(char(19), processing_started_at, 126) AS processing_started_at,
            CONVERT(char(19), processing_expires_at, 126) AS processing_expires_at,
            FORMAT(updated_at AT TIME ZONE 'UTC' AT TIME ZONE 'Eastern Standard Time', 'yyyy-MM-dd h:mm tt') AS updated_at,
            FORMAT(
                COALESCE(last_user_action.last_action_at, returns_record.created_at, submitted_at),
                'yyyy-MM-ddTHH:mm:ss.fffffff'
            ) + 'Z' AS last_action_at
        FROM search.Returns AS returns_record
        OUTER APPLY (
            SELECT TOP 1 activity.created_at AS last_action_at
            FROM search.mdec_return_activity_log AS activity
            WHERE activity.mdec_return_id = returns_record.mdec_return_id
              AND COALESCE(activity.actor_email, '') NOT LIKE 'system:%'
            ORDER BY activity.created_at DESC, activity.activity_id DESC
        ) AS last_user_action
        WHERE {' AND '.join(clauses)}
        ORDER BY COALESCE(last_user_action.last_action_at, returns_record.created_at, submitted_at) DESC,
                 returns_record.mdec_return_id DESC
        """,
        *params,
    )
    rows = _format_rows(cur)
    for row in rows:
        row["hard_copy_required"] = is_hard_copy_return(row)
    return rows


def get_return(conn, return_id):
    cur = conn.cursor()
    cur.execute("SELECT * FROM search.Returns WHERE mdec_return_id = ? AND is_active = 1", int(return_id))
    rows = _format_rows(cur)
    if not rows:
        return None
    rows[0]["hard_copy_required"] = is_hard_copy_return(rows[0])
    return rows[0]


def fetch_return_activity(conn, return_id):
    cur = conn.cursor()
    cur.execute(
        """
        SELECT
            activity_id,
            activity_type,
            old_value,
            new_value,
            activity_summary,
            actor_email,
            FORMAT(created_at AT TIME ZONE 'UTC' AT TIME ZONE 'Eastern Standard Time', 'yyyy-MM-dd h:mm tt') AS created_at
        FROM search.mdec_return_activity_log
        WHERE mdec_return_id = ?
          AND COALESCE(actor_email, '') NOT LIKE 'system:%'
        ORDER BY created_at DESC, activity_id DESC
        """,
        int(return_id),
    )
    return _format_rows(cur)


def claim_return_processing(conn, return_id, actor_email, takeover=False):
    """Atomically claim or refresh a 15-minute processing lock."""
    actor_email = clean_value(actor_email)
    if not actor_email:
        raise ValueError("Unable to identify the current user.")

    cur = conn.cursor()
    cur.execute(
        """
        SELECT processing_by, processing_started_at, processing_expires_at
        FROM search.Returns WITH (UPDLOCK, ROWLOCK)
        WHERE mdec_return_id = ? AND is_active = 1
        """,
        int(return_id),
    )
    row = cur.fetchone()
    if not row:
        return False

    current_owner, started_at, expires_at = row
    cur.execute("SELECT SYSUTCDATETIME()")
    now = cur.fetchone()[0]
    active_other_owner = (
        clean_value(current_owner)
        and str(current_owner).lower() != actor_email.lower()
        and expires_at is not None
        and expires_at > now
    )
    if active_other_owner and not takeover:
        conn.rollback()
        raise ReturnProcessingConflict(current_owner, started_at, expires_at)

    is_same_active_owner = (
        clean_value(current_owner)
        and str(current_owner).lower() == actor_email.lower()
        and expires_at is not None
        and expires_at > now
    )
    new_started_at = started_at if is_same_active_owner else now
    cur.execute(
        """
        UPDATE search.Returns
        SET processing_by = ?,
            processing_started_at = ?,
            processing_expires_at = DATEADD(MINUTE, 15, SYSUTCDATETIME())
        WHERE mdec_return_id = ? AND is_active = 1
        """,
        actor_email, new_started_at, int(return_id),
    )

    if active_other_owner and takeover:
        log_return_activity(
            cur,
            return_id,
            "processing_taken_over",
            f"Processing taken over from {current_owner}.",
            actor_email,
            current_owner,
            actor_email,
        )
    return True


def update_return_status(conn, return_id, status, actor_email, reason_for_hold=None):
    status = clean_value(status)
    cur = conn.cursor()
    cur.execute(
        """
        SELECT bcso_status, case_number, document_type, type_of_child_support,
               signature_value, date_signed
        FROM search.Returns
        WHERE mdec_return_id = ? AND is_active = 1
        """,
        int(return_id),
    )
    row = cur.fetchone()
    if not row:
        return False
    old_status = clean_value(row[0])
    record = {
        "case_number": row[1],
        "document_type": row[2],
        "type_of_child_support": row[3],
        "signature_value": row[4],
        "date_signed": row[5],
    }
    allowed_statuses = allowed_return_statuses(record)
    if status not in allowed_statuses:
        if is_hard_copy_return(record):
            raise ValueError("This return requires a hard copy and cannot be marked Uploaded.")
        raise ValueError("Hard Copy Returned is only available for returns matching the hard-copy filter.")
    if old_status == status and (status != "Hold" or not clean_value(reason_for_hold)):
        return True
    cur.execute(
        """
        UPDATE search.Returns
        SET bcso_status = ?,
            reason_for_hold = CASE WHEN ? = 'Hold' THEN ? ELSE NULL END,
            updated_at = SYSUTCDATETIME()
        WHERE mdec_return_id = ?
        """,
        status, status, clean_value(reason_for_hold), int(return_id),
    )
    summary = f"Status changed from {old_status or 'empty'} to {status}."
    if status == "Hold" and clean_value(reason_for_hold):
        summary += f" Reason: {clean_value(reason_for_hold)}"
    log_return_activity(cur, return_id, "status_changed", summary, actor_email, old_status, status)
    conn.commit()
    return True
