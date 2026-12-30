from flask import Flask, request, jsonify, render_template, redirect, session, send_file
from flask_cors import CORS
import os
import re
import string
import csv
import json
import gzip
import orjson
from concurrent.futures import ThreadPoolExecutor
from itsdangerous import BadData, URLSafeTimedSerializer
from sqlalchemy import event, exc as pool_errors
from sqlalchemy.pool import QueuePool
import tempfile
import threading
import uuid
import io
import zipfile
import base64
import binascii
import hashlib
import html
import requests
import time
from contextlib import contextmanager
import subprocess
import sys
from difflib import SequenceMatcher
import pandas as pd
import chardet
from PyPDF2 import PdfReader
from azure.storage.blob import (
    BlobSasPermissions,
    ContentSettings,
    ContainerClient,
    generate_blob_sas,
)
from db_connect import get_conn
from portal_audit import register_activity, write_activity
from daily_logs import search_daily_logs
from search_sql import ADDRESS_TOKEN_ALTERNATIVES, name_search_tokens, search_by_name, build_search_sql
from returns import (
    RETURN_STATUS_VALUES,
    ReturnProcessingConflict,
    claim_return_processing,
    ensure_returns_tables,
    fetch_return_activity,
    get_return,
    log_return_activity,
    normalize_return_payload,
    normalize_service_disposition,
    parse_cognito_entry_details,
    search_returns,
    update_return_status,
    upsert_return,
)
from mdec_civil_sync import sync_mdec_civil_documents
from public_civil import PUBLIC_CIVIL_FIELDS, normalize_public_case_number, public_civil_record
from datetime import timedelta, datetime, date, UTC
from zoneinfo import ZoneInfo
from werkzeug.utils import secure_filename


# ============================================================
# USER LOGIN
# ============================================================

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "dev-secret")
app.permanent_session_lifetime = timedelta(hours=12)
APT_SPLIT_RE = re.compile(r"(?i)\bapt\.?\s*#?\s*([A-Za-z0-9-]+)\b")
STREET_SUFFIXES = (
    "aly", "allee", "ave", "avenue", "blvd", "boulevard", "cir", "circle",
    "court", "ct", "dr", "drive", "hwy", "highway", "lane", "ln", "parkway",
    "pkwy", "pl", "place", "rd", "road", "st", "streat", "street", "ter",
    "terrace", "way",
)
STREET_SUFFIX_SPLIT_RE = re.compile(
    r"(?i)^(.*\b(?:"
    + "|".join(STREET_SUFFIXES)
    + r")\.?)(?:\s*,\s*|\s+)(.+)$"
)
ODYSSEY_FILE_DATE_RE = re.compile(r"(?i)^Odyssey-JobOutput-([A-Za-z]+ \d{1,2}, \d{4})")
_apt_backfill_attempted = False
# permanently disabled: apt backfill should not run during search requests
ENABLE_APT_BACKFILL_ON_SEARCH = False

COURT_DOC_TYPE_CANONICAL_TO_VALUES = {
    "BA - Body Attachment": ["BA - Body Attachment"],
    "BOL - Breach of Lease": ["BOL - Breach of Lease", "Breach of Lease"],
    "C - Civil": ["C - Civil"],
    "CD - Court Door Posting": ["CD- Court Door Posting", "CD - Court Door Posting"],
    "CJ - Confessed Judgement": ["CJ - Confessed Judgement"],
    "CRS - Criminal Summons": ["CRS - Criminal Summons"],
    "CS - Child Support": ["CS - Child Support"],
    "CSS - Child Support Subpoena": ["CSS - Child Support Subpoena"],
    "D - Divorce": ["D - Divorce"],
    "DBA - District Body Attachment": ["DBA - District Body Attachment"],
    "Failure to Pay Rent": ["Failure to Pay Rent"],
    "FTP - Failure to Pay": ["FTP - Failure to Pay"],
    "GP - Garnishment of Property": ["GP - Garnishment of Property"],
    "GW - Garnishment of Wages": ["GW - Garnishment of Wages"],
    "JD - Jury Duty": ["JD - Jury Duty"],
    "JPO - Juvenile Peace Order": ["JPO - Juvenile Peace Order"],
    "JS - Juvenile Summons": ["JS - Juvenile Summons"],
    "JSC - Juvenile Show Cause": ["JSC - Juvenile Show Cause"],
    "JSP - Juvenile Subpoena": ["JSP - Juvenile Supeona", "JSP - Juvenile Subpoena"],
    "JV - Juvenile": ["JV - Juvenile"],
    "OE - Oral Exam": ["OE - Oral Exam"],
    "OOS - Out of State": ["OOS - Out of State"],
    "P - Posting": ["P - Posting"],
    "PO - Peace Order": ["PO - Peace Order"],
    "PS - Paternity Summons": ["PS - Paternity Summons"],
    "RFS - BOL": ["RFS - BOL"],
    "RFS - Request for Service": ["RFS - Request for Service"],
    "RFS - WD": ["RFS - WD"],
    "RFS - THO": ["RFS -THO", "RFS - THO"],
    "RP - Replevin": ["RP - Replevin"],
    "RS - Receivership": ["RS - Receivership"],
    "S - Subpoena": ["S - Subpoena"],
    "SC - Show Cause": ["SC- Show Cause", "SC - Show Cause"],
    "SJR - Summons Juvenile Remote H": ["SJR - Summons Juvenile Remote H"],
    "SM - Summons": ["SM - Summons", "SM-Summons"],
    "SP - Subpoena": ["SP - Subpoena"],
    "SP - Subpoena Paternity": ["SP - Subpoena Paternity"],
    "ST - Summons for Trial": ["ST - Summons for Trial"],
    "Tenant Holding Over": ["Tenant Holding Over"],
    "THO - Tenant Holdover": ["THO - Tenant Holdover"],
    "WD - Wrongful Detainer": ["WD - Wrongful Detainer"],
    "WHC - Writ of Habeas Corpus": ["WHC - Writ of Habeas Corpus", "WHC- Habeas Corpus"],
    "WOE - Writ of Execution": ["WOE - Writ of Execution"],
    "WOP - Writ of Possession": [
        "WOP - Writ of Possesion",
        "WOP - Writ of Possession",
        "Writ of Possession",
    ],
    "WOPG - Writ of Possession - GRE": [
        "WOPG - Writ of Posession - GRE",
        "WOPG - Writ of Possession - GRE",
    ],
    "WOS - Writ of Summons": ["WOS - Writ of Summons"],
    "WOSC - Writ of Summons Child Su": ["WOSC - Writ of Summons Child Su"],
    "WOSP - Writ of Summons Paternit": ["WOSP - Writ of Summons Paternit"],
    "Wrongful Detainer-Grantor in Possession": ["Wrongful Detainer-Grantor in Possession"],
}
COURT_DOC_TYPE_OPTIONS = list(COURT_DOC_TYPE_CANONICAL_TO_VALUES.keys())

ADMIN_STATUS_CANONICAL_TO_VALUES = {
    "Cancelled": [
        "Cancelled - Moved",
        "Cancelled - Other",
        "Cancelled - Paid",
    ],
    "Non-Est": [
        "Non EST",
        "NON EST",
        "Non Est",
        "Non-Est",
        "NON-EST",
        "Non_Est",
    ],
    "Served": [
        "Served",
        "Served - In Office",
        "served in office",
    ],
}
ADMIN_STATUS_VARIATION_TO_CANONICAL = {
    value.strip().lower(): canonical
    for canonical, values in ADMIN_STATUS_CANONICAL_TO_VALUES.items()
    for value in values
}
ADMIN_STATUS_FALLBACK_OPTIONS = [
    "Active",
    "Attempted",
    "Cancelled",
    "Dismissed",
    "Expired",
    "Non-Est",
    "Quashed",
    "Served",
    "Valid",
]


def canonicalize_admin_status_option(value):
    text = str(value or "").strip()
    if not text:
        return ""
    return ADMIN_STATUS_VARIATION_TO_CANONICAL.get(text.lower(), text)


def get_admin_status_values(selected_value):
    selected = str(selected_value or "").strip()
    if not selected:
        return None
    return ADMIN_STATUS_CANONICAL_TO_VALUES.get(selected, [selected])


def get_admin_status_options():
    options = {canonicalize_admin_status_option(option) for option in ADMIN_STATUS_FALLBACK_OPTIONS}
    conn = None
    try:
        conn = get_conn()
        cur = conn.cursor()
        cur.execute("""
            SELECT DISTINCT LTRIM(RTRIM(warrant_status)) AS admin_status
            FROM search.records
            WHERE department = 'BCSO_ACTIVE_WARRANTS'
              AND warrant_status IS NOT NULL
              AND LTRIM(RTRIM(warrant_status)) <> ''
            UNION
            SELECT DISTINCT LTRIM(RTRIM(COALESCE(administrative_status, disposition, service_disp))) AS admin_status
            FROM search.records
            WHERE LOWER(LTRIM(RTRIM(COALESCE(department, '')))) = 'civil papers'
              AND COALESCE(administrative_status, disposition, service_disp) IS NOT NULL
              AND LTRIM(RTRIM(COALESCE(administrative_status, disposition, service_disp))) <> ''
        """)
        for row in cur.fetchall():
            value = canonicalize_admin_status_option(row[0])
            if value:
                options.add(value)

        if _dv_pdf_table_exists(cur):
            _ensure_dv_pdf_optional_columns(cur)
            if _dv_pdf_column_exists(cur, "csv_order_disposition"):
                cur.execute("""
                    SELECT DISTINCT LTRIM(RTRIM(csv_order_disposition)) AS admin_status
                    FROM search.dv_pdf_records
                    WHERE csv_order_disposition IS NOT NULL
                      AND LTRIM(RTRIM(csv_order_disposition)) <> ''
                """)
                for row in cur.fetchall():
                    value = canonicalize_admin_status_option(row[0])
                    if value:
                        options.add(value)
    except Exception as exc:
        print(f"WARN admin status options fallback used: {exc}")
    finally:
        if conn is not None:
            conn.close()

    return sorted(options, key=lambda value: value.lower())


def get_court_doc_type_values(selected_value):
    selected = (selected_value or "").strip()
    if not selected:
        return None
    if selected in COURT_DOC_TYPE_CANONICAL_TO_VALUES:
        return COURT_DOC_TYPE_CANONICAL_TO_VALUES[selected]
    return [selected]


def parse_civil_papers_datetime(value):
    """Parse Survey123/Make date values supplied as epoch milliseconds or text."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value

    text = str(value).strip()
    if not text:
        return None

    try:
        return datetime.fromtimestamp(int(text) / 1000, UTC).replace(tzinfo=None)
    except (TypeError, ValueError, OverflowError):
        pass

    for date_format in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, date_format)
        except ValueError:
            continue

    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def parse_request_json_lenient(req):
    """
    Parse request JSON with a fallback that tolerates raw control characters
    (like literal newlines) embedded in string values.
    """
    parsed = req.get_json(silent=True)
    if parsed is not None:
        return parsed

    raw_text = req.get_data(as_text=True) or ""
    if not raw_text.strip():
        return {}

    try:
        return json.loads(_escape_control_chars_inside_json_strings(raw_text))
    except Exception:
        return {}


def _escape_control_chars_inside_json_strings(text):
    escaped = []
    in_string = False
    backslash_run = 0

    for ch in text:
        if ch == "\\":
            escaped.append(ch)
            backslash_run += 1
            continue

        is_escaped_quote = ch == '"' and (backslash_run % 2 == 1)
        if ch == '"' and not is_escaped_quote:
            in_string = not in_string
            escaped.append(ch)
            backslash_run = 0
            continue

        backslash_run = 0

        if in_string:
            if ch == "\n":
                escaped.append("\\n")
                continue
            if ch == "\r":
                escaped.append("\\r")
                continue
            if ch == "\t":
                escaped.append("\\t")
                continue
            if ord(ch) < 0x20:
                escaped.append(f"\\u{ord(ch):04x}")
                continue

        escaped.append(ch)

    return "".join(escaped)

def geocode_address(address, include_confidence=False):
    if not address:
        return (None, None, None) if include_confidence else (None, None)

    address_text = str(address).strip().strip('"').strip("'")

    parts = [p.strip() for p in address_text.split(",") if p and p.strip()]
    if len(parts) >= 2:
        first_part = parts[0]
        second_part = parts[1]
        looks_like_leading_code = (
            bool(re.fullmatch(r"[A-Z0-9 ]{6,}", first_part, flags=re.IGNORECASE))
            and any(ch.isdigit() for ch in first_part)
            and bool(re.match(r"^\d+\s+\S+", second_part))
        )
        if looks_like_leading_code:
            parts = parts[1:]

    cleaned_text = ", ".join(parts) if parts else address_text
    zip_match = re.search(r"\b(\d{5})(?:-\d{4})?\b", cleaned_text)
    input_zip = zip_match.group(1) if zip_match else None

    url = "https://atlas.microsoft.com/search/address/json"
    key = os.getenv("AZURE_MAPS_KEY")

    if not key:
        print("ERROR: AZURE_MAPS_KEY is missing")
        return (None, None, None) if include_confidence else (None, None)

    query_candidates = [cleaned_text]
    if len(parts) >= 4:
        state_part = parts[-2].upper()
        city_part = parts[-3].upper()
        if ("MARYLAND" in state_part or state_part == "MD") and city_part != "BALTIMORE":
            baltimore_parts = parts[:]
            baltimore_parts[-3] = "Baltimore"
            forced_baltimore = ", ".join(baltimore_parts)
            if forced_baltimore not in query_candidates:
                query_candidates.append(forced_baltimore)

    try:
        for query in query_candidates:
            params = {
                "api-version": "1.0",
                "subscription-key": key,
                "query": query,
                "countrySet": "US",
                "limit": 5,
            }
            r = requests.get(url, params=params, timeout=5)
            print("GEOCODE STATUS:", r.status_code)

            if r.status_code != 200:
                print("GEOCODE ERROR:", r.text[:300])
                continue

            data = r.json()

            results = data.get("results") or []
            if results:
                def _postal5(value):
                    m = re.search(r"(\d{5})", str(value or ""))
                    return m.group(1) if m else None

                def _is_md(addr):
                    state_code = str(addr.get("countrySubdivisionCode") or "").upper()
                    state_name = str(addr.get("countrySubdivision") or "").upper()
                    return state_code in {"MD", "US-MD"} or "MARYLAND" in state_name

                def _score(result):
                    addr = result.get("address") or {}
                    score = 0
                    if input_zip and _postal5(addr.get("postalCode")) == input_zip:
                        score += 100
                    if _is_md(addr):
                        score += 10
                    return score + float(result.get("score") or 0.0)

                best = max(results, key=_score)
                pos = best["position"]
                confidence = best.get("score")
                if include_confidence:
                    return pos["lon"], pos["lat"], confidence
                return pos["lon"], pos["lat"]

        print("NO RESULTS FOR:", address)

    except Exception as e:
        print("GEOCODE EXCEPTION:", str(e))

    return (None, None, None) if include_confidence else (None, None)


def split_address_and_apt(address):
    if address is None:
        return None, None
    text = str(address).strip()
    if not text:
        return None, None

    match = APT_SPLIT_RE.search(text)
    if match:
        apt_value = match.group(1).strip().lstrip("#")
        cleaned = (text[:match.start()] + " " + text[match.end():]).strip()
        cleaned = re.sub(r"\s+,", ",", cleaned)
        cleaned = re.sub(r",\s*,", ", ", cleaned)
        cleaned = re.sub(r"\s{2,}", " ", cleaned).strip(" ,")
        return cleaned or None, (apt_value if apt_value else None)

    suffix_match = STREET_SUFFIX_SPLIT_RE.match(text)
    if not suffix_match:
        return text, None

    street = re.sub(r"\s{2,}", " ", suffix_match.group(1)).strip(" ,")
    trailing = suffix_match.group(2).strip(" ,")
    return (street or None), (trailing or None)


ADDRESS_SUFFIX_CANONICAL = {
    "street": "st", "avenue": "ave", "road": "rd", "boulevard": "blvd",
    "drive": "dr", "lane": "ln", "court": "ct", "place": "pl",
    "parkway": "pkwy", "highway": "hwy",
}
INLINE_UNIT_RE = re.compile(r"(?i)\b(?:apt\.?|apartment|unit|#)\s*#?\s*([A-Za-z0-9-]+)\b")


def normalize_address_piece(value):
    tokens = re.findall(r"[A-Za-z0-9]+", str(value or "").lower())
    return " ".join(ADDRESS_SUFFIX_CANONICAL.get(token, token) for token in tokens)


def address_identity(address, apt=None, city=None, state=None, postal_code=None):
    street = str(address or "").strip()
    unit = str(apt or "").strip().lstrip("#")
    inline_unit = INLINE_UNIT_RE.search(street)
    if inline_unit:
        if not unit:
            unit = inline_unit.group(1)
        street = (street[:inline_unit.start()] + " " + street[inline_unit.end():]).strip(" ,")
    pieces = [
        normalize_address_piece(street), normalize_address_piece(unit),
        normalize_address_piece(city), normalize_address_piece(state),
        normalize_address_piece(postal_code),
    ]
    key = "|".join(pieces)
    return {
        "address_key": key,
        "address": street or None,
        "apt": unit or None,
        "city": str(city or "").strip() or None,
        "state": str(state or "").strip() or None,
        "postal_code": str(postal_code or "").strip() or None,
    }


def ensure_address_notes_table(conn):
    cur = conn.cursor()
    cur.execute("""
        IF OBJECT_ID('search.address_notes', 'U') IS NULL
        BEGIN
            CREATE TABLE search.address_notes (
                address_note_id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
                address_key NVARCHAR(1000) NOT NULL,
                street_address NVARCHAR(1000) NOT NULL,
                apt_unit NVARCHAR(255) NULL,
                city NVARCHAR(255) NULL,
                state NVARCHAR(100) NULL,
                postal_code NVARCHAR(50) NULL,
                note NVARCHAR(4000) NOT NULL,
                created_by NVARCHAR(320) NULL,
                created_at DATETIME2 NOT NULL CONSTRAINT DF_address_notes_created_at DEFAULT SYSUTCDATETIME(),
                is_active BIT NOT NULL CONSTRAINT DF_address_notes_is_active DEFAULT (1)
            );
            CREATE INDEX IX_address_notes_key ON search.address_notes(address_key, is_active, created_at);
        END
    """)
    conn.commit()


def record_address_identity(record, source):
    if source == "Returns":
        return address_identity(record.get("service_address"), record.get("service_unit"))
    return address_identity(
        record.get("address"), record.get("apt"), record.get("city"),
        record.get("state"), record.get("postal_code"),
    )


def build_address_details(conn, source_rows):
    groups = {}
    seen_notes = set()
    note_fields = {
        "Records": ("notes",),
        "Daily Logs": ("notes_or_narrative", "additional_report"),
        "Returns": ("attempt_notes",),
    }
    for source, rows in source_rows:
        for row in rows:
            identity = record_address_identity(row, source)
            if not identity["address"] or not normalize_address_piece(identity["address"]):
                continue
            group = groups.setdefault(identity["address_key"], {**identity, "notes": []})
            for field in note_fields.get(source, ()):
                note = str(row.get(field) or "").strip()
                marker = (identity["address_key"], source, note.lower())
                if note and marker not in seen_notes:
                    seen_notes.add(marker)
                    group["notes"].append({"note": note, "source": source, "created_by": None, "created_at": None})

    if not groups:
        return {"count": 0, "records": []}

    ensure_address_notes_table(conn)
    keys = list(groups)
    cur = conn.cursor()
    placeholders = ", ".join("?" for _ in keys)
    cur.execute(f"""
        SELECT address_key, note, created_by,
               FORMAT(created_at AT TIME ZONE 'UTC' AT TIME ZONE 'Eastern Standard Time', 'yyyy-MM-dd h:mm tt')
        FROM search.address_notes
        WHERE is_active = 1 AND address_key IN ({placeholders})
        ORDER BY created_at ASC, address_note_id ASC
    """, keys)
    for key, note, created_by, created_at in cur.fetchall():
        if key in groups:
            groups[key]["notes"].append({
                "note": note, "source": "Address note", "created_by": created_by, "created_at": created_at,
            })
    records_with_notes = [group for group in groups.values() if group["notes"]]
    return {"count": len(records_with_notes), "records": records_with_notes}


@app.route("/address-notes", methods=["POST"])
def add_address_note():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    payload = request.get_json(silent=True) or {}
    note = str(payload.get("note") or "").strip()
    identity = address_identity(
        payload.get("address"), payload.get("apt"), payload.get("city"),
        payload.get("state"), payload.get("postal_code"),
    )
    if not identity["address"] or not normalize_address_piece(identity["address"]):
        return jsonify({"error": "Address is required."}), 400
    if not note:
        return jsonify({"error": "Note is required."}), 400
    if len(note) > 4000:
        return jsonify({"error": "Note must be 4,000 characters or fewer."}), 400

    conn = get_conn()
    try:
        ensure_address_notes_table(conn)
        cur = conn.cursor()
        actor = get_current_user_email(cur)
        cur.execute("""
            INSERT INTO search.address_notes (
                address_key, street_address, apt_unit, city, state, postal_code, note, created_by
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, identity["address_key"], identity["address"], identity["apt"], identity["city"],
             identity["state"], identity["postal_code"], note, actor)
        conn.commit()
    finally:
        conn.close()
    return jsonify({"status": "ok"}), 201


def backfill_landlord_tenant_apt(conn):
    cur = conn.cursor()
    cur.timeout = 5
    cur.execute("""
        SELECT TOP 2000 record_id, address, apt
        FROM search.records
        WHERE LOWER(LTRIM(RTRIM(department))) = 'field services department'
        AND address IS NOT NULL
        AND (
            apt IS NULL
            OR LTRIM(RTRIM(CAST(apt AS NVARCHAR(100)))) = ''
        )
        ORDER BY record_id DESC
    """)

    for record_id, address, existing_apt in cur.fetchall():
        normalized_address, parsed_apt = split_address_and_apt(address)
        clean_existing_apt = (str(existing_apt).strip() if existing_apt is not None else "")
        existing_match = APT_SPLIT_RE.search(clean_existing_apt)
        if existing_match:
            clean_existing_apt = existing_match.group(1).strip().lstrip("#")
        clean_existing_apt = clean_existing_apt or None
        apt_to_store = clean_existing_apt or parsed_apt
        if normalized_address != address or apt_to_store != existing_apt:
            cur.execute(
                "UPDATE search.records SET address = ?, apt = ? WHERE record_id = ?",
                normalized_address,
                apt_to_store,
                record_id,
            )


def get_current_permission() -> str:
    permission = (session.get("permission") or "").strip().lower()
    if permission:
        return permission

    user_id = session.get("user_id")
    if not user_id:
        return ""

    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT permission FROM search.users WHERE user_id = ?", user_id)
        row = cur.fetchone()
    finally:
        conn.close()

    permission = (row[0] if row and row[0] else "").strip().lower()
    session["permission"] = permission
    return permission


def can_edit_records() -> bool:
    return get_current_permission() in {"admin", "edit"}


def can_delete_records() -> bool:
    return get_current_permission() == "admin"


@app.route("/logout", methods=["POST"])
def logout():
    if "user_id" in session and (
        not session.get("logout_token")
        or request.form.get("logout_token") != session["logout_token"]
    ):
        return "Refresh the portal and try logging out again.", 403
    session.clear()
    return redirect("/login", code=303)


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "GET":
        return render_template("login.html")

    email = request.form["email"]
    password = request.form["password"]

    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT user_id, password_hash, must_change_password, permission
            FROM search.users
            WHERE email = ? AND is_active = 1
        """, email)
        row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        return render_template("login.html", error="Invalid email or password."), 401

    user_id, pw, must_change, permission = row

    if password != pw:
        return render_template("login.html", error="Invalid email or password."), 401
    session.permanent = True
    session["logout_token"] = uuid.uuid4().hex
    session["user_id"] = user_id
    session["permission"] = (permission or "").strip().lower()
    session["email"] = email.strip().lower()

    if must_change:
        return redirect("/change-password")

    return redirect("/")



def require_login():
    if "user_id" not in session:
        return redirect("/login")


def extract_odyssey_date_label(blob_name: str) -> str:
    match = ODYSSEY_FILE_DATE_RE.match(blob_name or "")
    return match.group(1).strip() if match else ""


def get_latest_landlord_tenant_file_date_label() -> str:
    if not CONNECTION_STRING:
        return ""

    container = ContainerClient.from_connection_string(CONNECTION_STRING, "fscsv")
    newest_blob = None
    newest_date = None
    for blob in container.list_blobs():
        name = blob.name
        if not name.startswith("Odyssey-JobOutput-"):
            continue
        if not name.lower().endswith("_with_apt_unit.csv"):
            continue

        label = extract_odyssey_date_label(name)
        parsed_date = None
        if label:
            try:
                parsed_date = datetime.strptime(label, "%B %d, %Y").date()
            except ValueError:
                parsed_date = None
        if parsed_date is None and blob.last_modified:
            parsed_date = blob.last_modified.date()
            label = parsed_date.strftime("%B %d, %Y")

        if parsed_date is None:
            continue

        if newest_date is None or parsed_date > newest_date:
            newest_date = parsed_date
            newest_blob = (name, label)

    return newest_blob[1] if newest_blob else ""


def ensure_dv_pdf_storage():
    os.makedirs(os.path.dirname(DV_PDF_CSV_PATH), exist_ok=True)
    if not os.path.exists(DV_PDF_CSV_PATH):
        with open(DV_PDF_CSV_PATH, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=["case_number", "respondent_name", "issue_date", "type", "pdf_download", "uploaded_at"],
            )
            writer.writeheader()


def _format_sql_date(value):
    if not value:
        return ""
    if hasattr(value, "strftime"):
        return value.strftime("%m/%d/%Y")
    return str(value)


def _format_sql_datetime(value):
    if not value:
        return ""
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def _dv_pdf_table_exists(cur):
    cur.execute(
        """
        SELECT 1
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = 'search' AND TABLE_NAME = 'dv_pdf_records'
        """
    )
    return cur.fetchone() is not None


def _ensure_dv_pdf_optional_columns(cur):
    cur.execute(
        """
        IF COL_LENGTH('search.dv_pdf_records', 'order_status') IS NULL
            ALTER TABLE search.dv_pdf_records ADD order_status NVARCHAR(255) NULL;
        IF COL_LENGTH('search.dv_pdf_records', 'source_message_id') IS NULL
            ALTER TABLE search.dv_pdf_records ADD source_message_id NVARCHAR(1000) NULL;
        IF COL_LENGTH('search.dv_pdf_records', 'source_attachment_id') IS NULL
            ALTER TABLE search.dv_pdf_records ADD source_attachment_id NVARCHAR(1000) NULL;
        """
    )


def _dv_pdf_column_exists(cur, column_name):
    cur.execute("SELECT COL_LENGTH('search.dv_pdf_records', ?) AS len_val", column_name)
    row = cur.fetchone()
    return row is not None and row[0] is not None


def _dv_search_date(value):
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None

@contextmanager
def _document_connection(existing):
    """Keep the transaction boundary of a standalone read when reusing a search connection."""
    conn = existing if existing is not None else get_conn()
    try:
        yield conn
    finally:
        if existing is None:
            conn.close()
        else:
            conn.rollback()


def _dv_date_clause(cur, filters):
    # Only push down a complete range on native dates. Keep legacy text dates
    # and all other matching rules in the same Python filter as CSV rows.
    start = _dv_search_date(filters.get("date_start"))
    end = _dv_search_date(filters.get("date_end"))
    if not start or not end or end.year == 9999:
        return "", ()
    cur.execute("""
        SELECT TYPE_NAME(system_type_id) FROM sys.columns
        WHERE object_id = OBJECT_ID('search.dv_pdf_records') AND name = 'issue_date'
    """)
    kind = cur.fetchone()
    if not kind or kind[0] not in ("date", "datetime2", "datetime", "smalldatetime"):
        return "", ()
    return "WHERE issue_date >= ? AND issue_date < ?", (start, end + timedelta(days=1))


def fetch_dv_pdf_records_from_sql(filters=None, connection=None):
    with _document_connection(connection) as conn:
        cur = conn.cursor()
        if not _dv_pdf_table_exists(cur):
            return []
        _ensure_dv_pdf_optional_columns(cur)
        reverse_geocode_expr = "'' AS reverse_geocode_output"
        if _dv_pdf_column_exists(cur, "csv_reverse_geocode_output"):
            reverse_geocode_expr = "csv_reverse_geocode_output AS reverse_geocode_output"

        order_disposition_expr = "'' AS order_disposition"
        if _dv_pdf_column_exists(cur, "csv_order_disposition"):
            order_disposition_expr = "csv_order_disposition AS order_disposition"

        clause, params = _dv_date_clause(cur, filters or {})
        cur.execute(
            f"""
            SELECT
                id,
                case_number,
                respondent_name,
                issue_date,
                {reverse_geocode_expr},
                order_type,
                {order_disposition_expr},
                order_status,
                pdf_download,
                uploaded_at
            FROM search.dv_pdf_records
            {clause}
            ORDER BY uploaded_at DESC, id DESC
            """, *params
        )
        rows = []
        for row in cur.fetchall():
            rows.append(
                {
                    "case_number": (row.case_number or "").strip(),
                    "respondent_name": (row.respondent_name or "").strip(),
                    "record_id": row.id,
                    "issue_date": _format_sql_date(row.issue_date),
                    "reverse_geocode_output": (row.reverse_geocode_output or "").strip(),
                    "order_type": (row.order_type or "").strip(),
                    "order_disposition": (row.order_disposition or "").strip(),
                    "order_status": (row.order_status or "").strip(),
                    "type": (row.order_type or "").strip(),
                    "pdf_download": (row.pdf_download or "").strip(),
                    "uploaded_at": _format_sql_datetime(row.uploaded_at),
                }
            )
        if clause and not rows:
            # A populated SQL table is authoritative even when no dates match.
            cur.execute("SELECT TOP (1) 1 FROM search.dv_pdf_records")
            if cur.fetchone():
                return None
    if filters is not None:
        return rows
    return enrich_dv_service_attempts(rows)


def read_dv_pdf_records(filters=None, connection=None, mark=None, defer_attempts=False):
    sql_rows = fetch_dv_pdf_records_from_sql(filters, connection)
    if mark:
        mark("dv_read")
    if sql_rows is None:
        return []
    if sql_rows:
        if filters is not None:
            matches = filter_dv_pdf_records(sql_rows, filters)
            if mark:
                mark("dv_filter")
            return matches if defer_attempts else enrich_dv_service_attempts(matches, connection)
        return sql_rows

    ensure_dv_pdf_storage()
    rows = []
    with open(DV_PDF_CSV_PATH, "r", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            rows.append(row)
    return filter_dv_pdf_records(rows, filters) if filters is not None else rows


def append_dv_pdf_record(record):
    ensure_dv_pdf_storage()
    with open(DV_PDF_CSV_PATH, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["case_number", "respondent_name", "issue_date", "type", "pdf_download", "uploaded_at"],
        )
        writer.writerow(record)


def find_duplicate_dv_pdf_record(case_number, respondent_name):
    normalized_case = (case_number or "").strip().lower()
    normalized_name = (respondent_name or "").strip().lower()
    if not normalized_case or not normalized_name:
        return None

    conn = get_conn()
    try:
        cur = conn.cursor()
        if _dv_pdf_table_exists(cur):
            _ensure_dv_pdf_optional_columns(cur)
            reverse_geocode_expr = "'' AS reverse_geocode_output"
            if _dv_pdf_column_exists(cur, "csv_reverse_geocode_output"):
                reverse_geocode_expr = "csv_reverse_geocode_output AS reverse_geocode_output"

            order_disposition_expr = "'' AS order_disposition"
            if _dv_pdf_column_exists(cur, "csv_order_disposition"):
                order_disposition_expr = "csv_order_disposition AS order_disposition"
            cur.execute(
                f"""
                SELECT TOP 1
                    case_number,
                    respondent_name,
                    issue_date,
                    {reverse_geocode_expr},
                    order_type,
                    {order_disposition_expr},
                    order_status,
                    pdf_download,
                    uploaded_at
                FROM search.dv_pdf_records
                WHERE LOWER(LTRIM(RTRIM(case_number))) = LOWER(LTRIM(RTRIM(?)))
                  AND LOWER(LTRIM(RTRIM(respondent_name))) = LOWER(LTRIM(RTRIM(?)))
                  AND is_reissue = 0
                ORDER BY uploaded_at DESC, id DESC
                """,
                case_number,
                respondent_name,
            )
            row = cur.fetchone()
            if row:
                return {
                    "case_number": (row.case_number or "").strip(),
                    "respondent_name": (row.respondent_name or "").strip(),
                    "issue_date": _format_sql_date(row.issue_date),
                    "reverse_geocode_output": (row.reverse_geocode_output or "").strip(),
                    "order_type": (row.order_type or "").strip(),
                    "order_disposition": (row.order_disposition or "").strip(),
                    "order_status": (row.order_status or "").strip(),
                    "type": (row.order_type or "").strip(),
                    "pdf_download": (row.pdf_download or "").strip(),
                    "uploaded_at": _format_sql_datetime(row.uploaded_at),
                }
    finally:
        conn.close()

    for row in read_dv_pdf_records():
        row_case = (row.get("case_number") or "").strip().lower()
        row_name = (row.get("respondent_name") or "").strip().lower()
        if row_case == normalized_case and row_name == normalized_name:
            return row
    return None


def insert_dv_pdf_record_in_sql(record, is_reissue):
    issue_date = (record.get("issue_date") or "").strip()
    issue_date_value = None
    if issue_date:
        try:
            issue_date_value = datetime.strptime(issue_date, "%m/%d/%Y").date()
        except ValueError:
            issue_date_value = None

    uploaded_at = (record.get("uploaded_at") or "").strip()
    uploaded_at_value = None
    if uploaded_at:
        try:
            uploaded_at_value = datetime.strptime(uploaded_at, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            uploaded_at_value = None

    conn = get_conn()
    try:
        cur = conn.cursor()
        if not _dv_pdf_table_exists(cur):
            raise RuntimeError("SQL table search.dv_pdf_records does not exist.")
        _ensure_dv_pdf_optional_columns(cur)
        if uploaded_at_value is None:
            cur.execute(
                """
                INSERT INTO search.dv_pdf_records
                    (case_number, respondent_name, issue_date, order_type, order_status, blob_name, pdf_download, uploaded_at, is_reissue)
                VALUES (?, ?, ?, ?, ?, ?, ?, SYSUTCDATETIME(), ?)
                """,
                record.get("case_number", ""),
                record.get("respondent_name", ""),
                issue_date_value,
                record.get("order_type", record.get("type", "")),
                record.get("order_status", ""),
                (record.get("pdf_download") or "").replace("/dv-pdf/file/", "", 1),
                record.get("pdf_download", ""),
                1 if is_reissue else 0,
            )
        else:
            cur.execute(
                """
                INSERT INTO search.dv_pdf_records
                    (case_number, respondent_name, issue_date, order_type, order_status, blob_name, pdf_download, uploaded_at, is_reissue)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                record.get("case_number", ""),
                record.get("respondent_name", ""),
                issue_date_value,
                record.get("order_type", record.get("type", "")),
                record.get("order_status", ""),
                (record.get("pdf_download") or "").replace("/dv-pdf/file/", "", 1),
                record.get("pdf_download", ""),
                uploaded_at_value.strftime("%Y-%m-%d %H:%M:%S"),
                1 if is_reissue else 0,
            )
        conn.commit()
    finally:
        conn.close()


def build_dv_pdf_csv_bytes(records):
    buffer = io.StringIO()
    writer = csv.DictWriter(
        buffer,
        fieldnames=[
            "case_number",
            "respondent_name",
            "issue_date",
            "reverse_geocode_output",
            "order_type",
            "order_disposition",
            "order_status",
            "pdf_download",
            "uploaded_at",
        ],
    )
    writer.writeheader()
    for row in records:
        writer.writerow(
            {
                "case_number": row.get("case_number", ""),
                "respondent_name": row.get("respondent_name", ""),
                "issue_date": row.get("issue_date", ""),
                "reverse_geocode_output": row.get("reverse_geocode_output", ""),
                "order_type": row.get("order_type", row.get("type", "")),
                "order_disposition": row.get("order_disposition", ""),
                "order_status": row.get("order_status", ""),
                "pdf_download": row.get("pdf_download", ""),
                "uploaded_at": row.get("uploaded_at", ""),
            }
        )
    return buffer.getvalue().encode("utf-8")


def sync_dv_pdf_csv_to_local_and_blob():
    records = fetch_dv_pdf_records_from_sql()
    if not records:
        return

    ensure_dv_pdf_storage()
    with open(DV_PDF_CSV_PATH, "wb") as f:
        f.write(build_dv_pdf_csv_bytes(records))

    if CONNECTION_STRING:
        container = ContainerClient.from_connection_string(CONNECTION_STRING, DV_PDF_BLOB_CONTAINER)
        try:
            container.create_container()
        except Exception:
            pass
        blob = container.get_blob_client(DV_PDF_CSV_BLOB_NAME)
        blob.upload_blob(
            build_dv_pdf_csv_bytes(records),
            overwrite=True,
            content_settings=ContentSettings(content_type="text/csv"),
        )


def extract_text_with_doc_intelligence(pdf_path):
    endpoint = (os.getenv("DOC_INTELLIGENCE_ENDPOINT") or "").strip().rstrip("/")
    key = (os.getenv("DOC_INTELLIGENCE_KEY") or "").strip()
    if not endpoint or not key:
        raise RuntimeError(
            "Missing DOC_INTELLIGENCE_ENDPOINT or DOC_INTELLIGENCE_KEY env vars."
        )

    analyze_url = (
        f"{endpoint}/formrecognizer/documentModels/prebuilt-read:analyze"
        f"?api-version=2023-07-31"
    )
    pdf_sas_url, blob_name = upload_pdf_to_blob_and_get_sas_url(pdf_path)

    start = requests.post(
        analyze_url,
        headers={
            "Ocp-Apim-Subscription-Key": key,
            "Content-Type": "application/json",
        },
        json={"urlSource": pdf_sas_url},
        timeout=30,
    )
    if start.status_code != 202:
        raise RuntimeError(
            f"Document Intelligence analyze start failed ({start.status_code}): {start.text[:300]}"
        )

    operation_url = start.headers.get("operation-location")
    if not operation_url:
        raise RuntimeError("Document Intelligence response missing operation-location header.")

    status = "notStarted"
    payload = {}
    for _ in range(30):
        poll = requests.get(
            operation_url,
            headers={"Ocp-Apim-Subscription-Key": key},
            timeout=30,
        )
        if poll.status_code != 200:
            raise RuntimeError(
                f"Document Intelligence polling failed ({poll.status_code}): {poll.text[:300]}"
            )
        payload = poll.json()
        status = (payload.get("status") or "").lower()
        if status in {"succeeded", "failed"}:
            break
        time.sleep(1)

    if status != "succeeded":
        raise RuntimeError(f"Document Intelligence analysis did not succeed (status={status}).")

    analyze_result = payload.get("analyzeResult") or {}
    pages = analyze_result.get("pages") or []
    page_texts = []
    for page in pages:
        lines = page.get("lines") or []
        page_text = "\n".join([(line.get("content") or "") for line in lines]).strip()
        page_texts.append(page_text)

    # Fallback to full content if pages payload is empty
    if not page_texts:
        content = (analyze_result.get("content") or "").strip()
        if content:
            page_texts = [content]

    return page_texts, blob_name


def _connection_string_value(connection_string, key_name):
    for part in connection_string.split(";"):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        if key.strip().lower() == key_name.lower():
            return value.strip()
    return ""


def upload_pdf_to_blob_and_get_sas_url(pdf_path):
    # DV PDF storage intentionally uses connection-string + container only.
    blob_name = f"{DV_PDF_BLOB_PREFIX}/{os.path.basename(pdf_path)}"
    if not CONNECTION_STRING:
        raise RuntimeError(
            "Missing AZURE_STORAGE_CONNECTION_STRING env var (required for DV PDF blob uploads)."
        )

    container = ContainerClient.from_connection_string(CONNECTION_STRING, DV_PDF_BLOB_CONTAINER)
    try:
        container.create_container()
    except Exception:
        pass

    blob = container.get_blob_client(blob_name)
    with open(pdf_path, "rb") as f:
        blob.upload_blob(
            f,
            overwrite=True,
            content_settings=ContentSettings(content_type="application/pdf"),
        )

    account_name = _connection_string_value(CONNECTION_STRING, "AccountName")
    account_key = _connection_string_value(CONNECTION_STRING, "AccountKey")
    if not account_name or not account_key:
        raise RuntimeError(
            "AZURE_STORAGE_CONNECTION_STRING must include AccountName and AccountKey "
            "to generate a temporary SAS URL."
        )

    sas_start = datetime.now(UTC) - timedelta(minutes=5)
    sas_expiry = datetime.now(UTC) + timedelta(minutes=DV_PDF_BLOB_SAS_MINUTES)
    sas_token = generate_blob_sas(
        account_name=account_name,
        container_name=DV_PDF_BLOB_CONTAINER,
        blob_name=blob_name,
        account_key=account_key,
        permission=BlobSasPermissions(read=True),
        start=sas_start,
        expiry=sas_expiry,
        protocol="https",
    )
    return f"{blob.url}?{sas_token}", blob_name


def extract_dv_pdf_data(pdf_path):
    page_text, blob_name = extract_text_with_doc_intelligence(pdf_path)
    full_text = "\n".join(page_text)
    if not full_text.strip():
        raise RuntimeError("No extractable text found from Document Intelligence.")
    page1_text = page_text[0] if page_text else ""
    page5_text = page_text[4] if len(page_text) >= 5 else full_text

    case_match = re.search(r"Case No\.\s*([A-Z0-9-]+)", full_text, flags=re.IGNORECASE)
    case_number = case_match.group(1).strip().upper() if case_match else ""

    respondent_match = re.search(r"RESPONDENT\s+([A-Z][A-Z\s.'-]+)", page1_text)
    respondent_name = ""
    if respondent_match:
        respondent_name = respondent_match.group(1).split("\n")[0].strip()

    type_patterns = [
        r"(TEMPORARY PROTECTIVE ORDER)",
        r"(INTERIM PROTECTIVE ORDER)",
        r"(FINAL PROTECTIVE ORDER)",
    ]
    order_type = ""
    for pattern in type_patterns:
        match = re.search(pattern, page1_text, flags=re.IGNORECASE)
        if match:
            order_type = match.group(1).upper().strip()
            break
    if not order_type:
        match = re.search(r"CERTIFICATION OF\s+([A-Z ]+ORDER)", page5_text, flags=re.IGNORECASE)
        if match:
            order_type = re.sub(r"\s+", " ", match.group(1)).upper().strip()

    issue_match = re.search(r"Date:\s*(\d{2}/\d{2}/\d{4})", page5_text, flags=re.IGNORECASE)
    issue_date = issue_match.group(1) if issue_match else ""

    return {
        "case_number": case_number,
        "respondent_name": respondent_name,
        "issue_date": issue_date,
        "type": order_type,
        "blob_name": blob_name,
    }


def _normalize_dv_csv_column_name(label):
    text = re.sub(r"[^a-z0-9]+", "_", (label or "").strip().lower()).strip("_")
    if not text:
        return ""
    return f"csv_{text}"


def _resolve_existing_dv_columns(cur, column_names):
    existing = []
    for name in column_names:
        if name and _dv_pdf_column_exists(cur, name):
            existing.append(name)
    return existing


def build_dv_email_record(payload):
    entry_details = payload.get("entry_details") or {}
    subject = str(payload.get("subject") or "").strip()

    record = {
        "case_number": _dv_email_field(entry_details, "Case Number", "Warrant Case Number"),
        "respondent_name": _dv_email_field(entry_details, "Respondent Name"),
        "issue_date": _dv_email_field(entry_details, "Date Order Was Issued"),
        "order_type": _dv_email_field(entry_details, "Order Type"),
        "order_status": _dv_email_field(entry_details, "Order Status"),
        "blob_name": str(payload.get("blob_name") or "").strip(),
        "pdf_download": str(payload.get("pdf_download") or "").strip(),
        "uploaded_at": datetime.now(UTC),
        "is_reissue": 1 if "reissue" in subject.lower() else 0,
        "source_row_json": json.dumps(payload, ensure_ascii=False),
        "source_csv_name": "email_dv_order",
        "source_message_id": str(payload.get("source_message_id") or "").strip(),
        "source_attachment_id": str(payload.get("source_attachment_id") or "").strip(),
    }

    alias_columns = {
        "disposition of order": "csv_order_disposition",
        "order disposition": "csv_order_disposition",
    }
    csv_fields = {}
    for key, value in entry_details.items():
        col = _normalize_dv_csv_column_name(key)
        if col:
            csv_fields[col] = "" if value is None else str(value).strip()
        alias_col = alias_columns.get((key or "").strip().lower())
        if alias_col:
            csv_fields[alias_col] = "" if value is None else str(value).strip()

    return record, csv_fields


def _dv_email_field(entry_details, *labels):
    normalized = {
        re.sub(r"[^A-Z0-9]", "", str(key).upper()): value
        for key, value in (entry_details or {}).items()
    }
    for label in labels:
        value = normalized.get(re.sub(r"[^A-Z0-9]", "", label.upper()))
        if value is not None:
            return str(value).strip()
    return ""


def select_dv_order_pdf_attachment(attachments):
    pdfs = [
        item for item in (attachments or [])
        if str(item.get("name") or "").lower().endswith(".pdf")
        and item.get("id")
    ]
    if not pdfs:
        return None
    # The order packet is normally the largest PDF. Prefer a non-inline file when
    # Graph reports inline signature assets alongside the actual attachment.
    return max(
        pdfs,
        key=lambda item: (
            not bool(item.get("isInline")),
            int(item.get("size") or 0),
        ),
    )


def upload_dv_order_email_pdf(file_bytes, case_number, message_id, filename):
    safe_filename = secure_filename(filename) or "dv-order.pdf"
    case_key = normalize_case_number_for_blob(case_number)
    message_key = hashlib.sha256(str(message_id or "").encode("utf-8")).hexdigest()[:20]
    blob_name = f"{DV_PDF_EMAIL_FILES_PREFIX}/{case_key}/{message_key}_{safe_filename}"
    container = get_dv_files_container()
    try:
        container.create_container()
    except Exception:
        pass
    blob = container.get_blob_client(blob_name)
    if not blob.exists():
        blob.upload_blob(
            file_bytes,
            overwrite=False,
            content_settings=ContentSettings(content_type="application/pdf"),
            metadata={
                "case_number": str(case_number)[:128],
                "original_filename": safe_filename[:200],
                "source": "dv_order_email",
            },
        )
    return blob_name


def attach_pdf_to_existing_dv_email_record(
    case_number,
    respondent_name,
    blob_name,
    record_id=None,
    message_id=None,
    attachment_id=None,
):
    if not case_number or not respondent_name or not blob_name:
        return False
    pdf_download = f"/dv-pdf/file/{blob_name}"
    conn = get_conn()
    try:
        cur = conn.cursor()
        _ensure_dv_pdf_optional_columns(cur)
        cur.execute(
            """
            UPDATE search.dv_pdf_records
            SET blob_name = ?, pdf_download = ?,
                source_message_id = COALESCE(NULLIF(source_message_id, ''), ?),
                source_attachment_id = COALESCE(NULLIF(source_attachment_id, ''), ?)
            WHERE id = COALESCE(?, (
                SELECT TOP (1) id
                FROM search.dv_pdf_records
                WHERE LOWER(LTRIM(RTRIM(case_number))) = LOWER(LTRIM(RTRIM(?)))
                  AND LOWER(LTRIM(RTRIM(respondent_name))) = LOWER(LTRIM(RTRIM(?)))
                  AND (NULLIF(LTRIM(RTRIM(blob_name)), '') IS NULL
                       OR NULLIF(LTRIM(RTRIM(pdf_download)), '') IS NULL)
                ORDER BY is_reissue ASC, uploaded_at DESC, id DESC
            ))
              AND (NULLIF(LTRIM(RTRIM(blob_name)), '') IS NULL
                   OR NULLIF(LTRIM(RTRIM(pdf_download)), '') IS NULL)
            """,
            blob_name,
            pdf_download,
            message_id,
            attachment_id,
            record_id,
            case_number,
            respondent_name,
        )
        updated = cur.rowcount > 0
        conn.commit()
        return updated
    finally:
        conn.close()


def find_dv_email_record_by_message_id(message_id):
    if not message_id:
        return None
    conn = get_conn()
    try:
        cur = conn.cursor()
        if not _dv_pdf_table_exists(cur):
            return None
        _ensure_dv_pdf_optional_columns(cur)
        cur.execute(
            """
            SELECT TOP (1) id, pdf_download
            FROM search.dv_pdf_records
            WHERE source_message_id = ?
               OR CASE WHEN ISJSON(source_row_json) = 1
                       THEN JSON_VALUE(source_row_json, '$.source_message_id')
                  END = ?
            ORDER BY id DESC
            """,
            message_id,
            message_id,
        )
        row = cur.fetchone()
        if not row:
            return None
        return {"record_id": int(row[0]), "pdf_download": (row[1] or "").strip()}
    finally:
        conn.close()


def insert_dv_email_record_in_sql(payload):
    record, csv_fields = build_dv_email_record(payload)
    if not record.get("case_number") or not record.get("respondent_name"):
        raise RuntimeError("Missing required DV email fields: case_number/respondent_name")

    conn = get_conn()
    cur = conn.cursor()
    try:
        if not _dv_pdf_table_exists(cur):
            raise RuntimeError("SQL table search.dv_pdf_records does not exist.")
        _ensure_dv_pdf_optional_columns(cur)

        base_columns = [
            "case_number", "respondent_name", "issue_date", "order_type", "order_status",
            "blob_name", "pdf_download", "uploaded_at", "is_reissue", "source_row_json", "source_csv_name",
            "source_message_id", "source_attachment_id",
        ]
        dynamic_columns = _resolve_existing_dv_columns(cur, sorted(csv_fields.keys()))
        all_columns = base_columns + dynamic_columns
        placeholders = ", ".join(["?"] * len(all_columns))
        sql = f"INSERT INTO search.dv_pdf_records ({', '.join(all_columns)}) VALUES ({placeholders})"

        values = [record.get(col) for col in base_columns] + [csv_fields.get(col) for col in dynamic_columns]
        cur.execute(sql, *values)
        conn.commit()
    finally:
        conn.close()


def normalize_dv_case_number(value):
    return re.sub(r"[^A-Z0-9]", "", str(value or "").upper())


def parse_service_attempt_email_fields(body_content):
    rows = re.findall(
        r"<tr[^>]*>\s*<t[dh][^>]*>(.*?)</t[dh]>\s*<t[dh][^>]*>(.*?)</t[dh]>\s*</tr>",
        body_content or "",
        flags=re.IGNORECASE | re.DOTALL,
    )
    fields = {}
    for raw_key, raw_value in rows:
        key = html.unescape(re.sub(r"<[^>]+>", " ", raw_key or ""))
        value = html.unescape(re.sub(r"<[^>]+>", " ", raw_value or ""))
        key = re.sub(r"\s+", " ", key).strip()
        value = re.sub(r"\s+", " ", value).strip()
        if key:
            fields[key] = value
    if not fields:
        body_text = html.unescape(re.sub(r"<[^>]+>", "\n", body_content or ""))
        for line in body_text.splitlines():
            text_line = re.sub(r"\s+", " ", line).strip()
            if not text_line or ":" not in text_line:
                continue
            key, value = text_line.split(":", 1)
            if key.strip() and value.strip():
                fields[key.strip()] = value.strip()
    return fields


def _service_attempt_field(fields, *labels):
    normalized = {re.sub(r"[^A-Z0-9]", "", str(k).upper()): v for k, v in (fields or {}).items()}
    for label in labels:
        value = normalized.get(re.sub(r"[^A-Z0-9]", "", label.upper()))
        if value is not None:
            return str(value).strip()
    return ""


def _parse_service_attempt_datetime(value):
    text = str(value or "").strip()
    for fmt in ("%m/%d/%Y %H:%M", "%m/%d/%Y %I:%M %p", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def service_attempt_dedupe_key(message_id, attachment_id):
    source = f"{message_id or ''}|{attachment_id or ''}"
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def ensure_dv_service_attempts_table(conn):
    cur = conn.cursor()
    cur.execute("""
        IF OBJECT_ID('search.dv_service_attempts', 'U') IS NULL
        BEGIN
            CREATE TABLE search.dv_service_attempts (
                id BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
                dv_pdf_record_id INT NULL,
                normalized_case_number NVARCHAR(128) NOT NULL,
                case_number NVARCHAR(128) NOT NULL,
                order_type NVARCHAR(255) NULL,
                respondent_name NVARCHAR(500) NULL,
                reporting_member NVARCHAR(500) NULL,
                reporting_member_email NVARCHAR(320) NULL,
                address_attempted NVARCHAR(1000) NULL,
                attempt_disposition NVARCHAR(255) NULL,
                arrival_at DATETIME2 NULL,
                clear_at DATETIME2 NULL,
                details_json NVARCHAR(MAX) NOT NULL,
                mailbox NVARCHAR(320) NULL,
                dedupe_key CHAR(64) NOT NULL,
                message_id NVARCHAR(1000) NOT NULL,
                attachment_id NVARCHAR(1000) NOT NULL,
                original_filename NVARCHAR(500) NULL,
                blob_name NVARCHAR(1000) NOT NULL,
                email_received_at DATETIME2 NULL,
                created_at DATETIME2 NOT NULL CONSTRAINT DF_dv_service_attempts_created_at DEFAULT SYSUTCDATETIME(),
                CONSTRAINT UQ_dv_service_attempts_dedupe_key UNIQUE (dedupe_key)
            );
            CREATE INDEX IX_dv_service_attempts_case ON search.dv_service_attempts(normalized_case_number);
            CREATE INDEX IX_dv_service_attempts_record ON search.dv_service_attempts(dv_pdf_record_id);
        END
    """)
    conn.commit()


def reconcile_dv_service_attempts(conn):
    cur = conn.cursor()
    cur.execute("""
        UPDATE attempt
        SET dv_pdf_record_id = matched.id
        FROM search.dv_service_attempts AS attempt
        CROSS APPLY (
            SELECT TOP (1) dv.id
            FROM search.dv_pdf_records AS dv
            WHERE REPLACE(REPLACE(UPPER(LTRIM(RTRIM(dv.case_number))), '-', ''), ' ', '') = attempt.normalized_case_number
            ORDER BY dv.is_reissue ASC, dv.uploaded_at DESC, dv.id DESC
        ) AS matched
        WHERE attempt.dv_pdf_record_id IS NULL
    """)
    conn.commit()


def insert_dv_service_attempt(conn, payload):
    ensure_dv_service_attempts_table(conn)
    fields = payload.get("fields") or {}
    case_number = _service_attempt_field(fields, "CASE NUMBER") or str(payload.get("case_number") or "").strip()
    normalized_case = normalize_dv_case_number(case_number)
    if not normalized_case:
        raise RuntimeError("Service attempt email is missing a case number.")
    dedupe_key = service_attempt_dedupe_key(payload.get("message_id"), payload.get("attachment_id"))

    cur = conn.cursor()
    cur.execute("""
        SELECT TOP (1) id
        FROM search.dv_pdf_records
        WHERE REPLACE(REPLACE(UPPER(LTRIM(RTRIM(case_number))), '-', ''), ' ', '') = ?
        ORDER BY is_reissue ASC, uploaded_at DESC, id DESC
    """, normalized_case)
    match = cur.fetchone()
    record_id = int(match[0]) if match else None
    cur.execute("""
        IF NOT EXISTS (
            SELECT 1 FROM search.dv_service_attempts WHERE dedupe_key = ?
        )
        BEGIN
            INSERT INTO search.dv_service_attempts (
                dv_pdf_record_id, normalized_case_number, case_number, order_type, respondent_name,
                reporting_member, reporting_member_email, address_attempted, attempt_disposition,
                arrival_at, clear_at, details_json, mailbox, dedupe_key, message_id, attachment_id,
                original_filename, blob_name, email_received_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        END
    """,
        dedupe_key, record_id, normalized_case, case_number,
        _service_attempt_field(fields, "ORDER TYPE"), _service_attempt_field(fields, "RESPONDENT NAME"),
        _service_attempt_field(fields, "REPORTING MEMBER"), _service_attempt_field(fields, "REPORTING MEMBER EMAIL"),
        _service_attempt_field(fields, "ADDRESS ATTEMPTED"), _service_attempt_field(fields, "ATTEMPT DISPOSITION"),
        _parse_service_attempt_datetime(_service_attempt_field(fields, "ARRIVAL DATE AND TIME")),
        _parse_service_attempt_datetime(_service_attempt_field(fields, "CLEAR DATE AND TIME")),
        json.dumps(fields, ensure_ascii=False), payload.get("mailbox"), dedupe_key, payload.get("message_id"),
        payload.get("attachment_id"), payload.get("original_filename"), payload.get("blob_name"),
        parse_graph_datetime(payload.get("email_received_at")) if isinstance(payload.get("email_received_at"), str) else payload.get("email_received_at"),
    )
    conn.commit()
    return record_id


def fetch_dv_service_attempts_for_records(record_ids, connection=None, *, strict=False):
    ids = [int(value) for value in record_ids if value]
    if not ids:
        return {}
    try:
        with _document_connection(connection) as conn:
            ensure_dv_service_attempts_table(conn)
            reconcile_dv_service_attempts(conn)
            cur = conn.cursor()
            output = {}
            for offset in range(0, len(ids), 1000):
                batch = ids[offset:offset + 1000]
                placeholders = ", ".join("?" for _ in batch)
                cur.execute(f"""
                    SELECT id, dv_pdf_record_id, attempt_disposition, arrival_at, clear_at,
                           reporting_member, reporting_member_email, address_attempted,
                           original_filename, details_json
                    FROM search.dv_service_attempts
                    WHERE dv_pdf_record_id IN ({placeholders})
                    ORDER BY COALESCE(clear_at, arrival_at, email_received_at, created_at) DESC, id DESC
                """, *batch)
                for row in cur.fetchall():
                    try:
                        fields = json.loads(row[9] or "{}")
                    except (TypeError, ValueError):
                        fields = {}
                    item = {
                        "id": int(row[0]), "attempt_disposition": row[2] or "Attempt",
                        "arrival_at": _format_sql_datetime(row[3]), "clear_at": _format_sql_datetime(row[4]),
                        "reporting_member": row[5] or "", "reporting_member_email": row[6] or "",
                        "address_attempted": row[7] or "", "original_filename": row[8] or "Service Attempt.pdf",
                        "fields": fields, "download_url": f"/dv-pdf/attempts/{int(row[0])}/download",
                    }
                    output.setdefault(int(row[1]), []).append(item)
            return output
    except Exception as exc:
        if strict:
            raise
        print(f"[DV SERVICE ATTEMPTS] Unable to enrich DV PDF records: {exc}")
        return {}


def enrich_dv_service_attempts(records, connection=None):
    history = fetch_dv_service_attempts_for_records([row.get("record_id") for row in records], connection)
    for row in records:
        attempts = history.get(row.get("record_id"), [])
        row["service_attempts"] = attempts
        row["attempt_count"] = len(attempts)
    return records


def download_graph_pdf_attachment(headers, mailbox, message_id, attachment):
    content_bytes = attachment.get("contentBytes")
    if not content_bytes:
        attachment_id = attachment.get("id")
        response = requests.get(
            f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/attachments/{attachment_id}",
            headers=headers,
            timeout=30,
        )
        response.raise_for_status()
        content_bytes = response.json().get("contentBytes")
    if not content_bytes:
        raise RuntimeError("PDF attachment content was unavailable from Microsoft Graph.")
    try:
        return base64.b64decode(content_bytes, validate=True)
    except (ValueError, TypeError, binascii.Error) as exc:
        raise RuntimeError("PDF attachment returned invalid base64 content.") from exc


def get_graph_dv_order_pdf(headers, mailbox, message_id):
    response = requests.get(
        f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/attachments",
        headers=headers,
        timeout=30,
    )
    response.raise_for_status()
    attachment = select_dv_order_pdf_attachment(response.json().get("value", []))
    if not attachment:
        return None, None
    return attachment, download_graph_pdf_attachment(
        headers, mailbox, message_id, attachment
    )


def select_processed_dv_email_batch(messages, limit=None, offset=0):
    ordered = sorted(
        messages,
        key=lambda message: (
            (message.get("receivedDateTime") or ""),
            (message.get("id") or ""),
        ),
    )
    start = max(0, int(offset or 0))
    end = None if limit is None else start + max(1, int(limit))
    return ordered[start:end]


def ingest_dv_email_payloads_for_run(
    include_processed=False,
    processed_limit=None,
    processed_offset=0,
    processed_only=False,
):
    tenant_id = (os.getenv("MS_GRAPH_TENANT_ID") or "").strip()
    client_id = (os.getenv("MS_GRAPH_CLIENT_ID") or "").strip()
    client_secret = (os.getenv("MS_GRAPH_CLIENT_SECRET") or "").strip()
    mailbox = (os.getenv("DV_EMAIL_MAILBOX") or "sheriff.records@baltimorecitysheriff.gov").strip()
    processed_folder = (os.getenv("DV_EMAIL_PROCESSED_FOLDER") or "processed").strip()

    print(
        f"[DV EMAIL] Starting ingest. mailbox={mailbox}, processed_folder={processed_folder}, "
        f"graph_configured={bool(tenant_id and client_id and client_secret)}"
    )

    if tenant_id and client_id and client_secret:
        print("[DV EMAIL] Using Microsoft Graph mailbox mode.")
        try:
            token_resp = requests.post(
            f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "scope": "https://graph.microsoft.com/.default",
                "grant_type": "client_credentials",
            },
            timeout=30,
            )
            if token_resp.status_code >= 400:
                print(f"[DV EMAIL] Token request failed status={token_resp.status_code} body={token_resp.text[:800]}")
            token_resp.raise_for_status()
            access_token = token_resp.json().get("access_token")
            if not access_token:
                raise RuntimeError("Failed to obtain Graph API access token.")

            headers = {
                "Authorization": f"Bearer {access_token}",
                "Prefer": 'IdType="ImmutableId"',
            }
            messages = []
            if not processed_only:
                messages_url = (
                    f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders/inbox/messages"
                    "?$top=200"
                    "&$select=id,subject,body,receivedDateTime,from,conversationId"
                    "&$filter=startsWith(subject,'DV Order')"
                )
                while messages_url:
                    msg_resp = requests.get(messages_url, headers=headers, timeout=30)
                    if msg_resp.status_code >= 400:
                        print(f"[DV EMAIL] Message query failed status={msg_resp.status_code} body={msg_resp.text[:800]}")
                    msg_resp.raise_for_status()
                    payload = msg_resp.json()
                    messages.extend(payload.get("value", []))
                    messages_url = payload.get("@odata.nextLink")
            messages.sort(key=lambda m: m.get("receivedDateTime") or "")
            print(f"[DV EMAIL] Inbox DV Order candidates found: {len(messages)}")

            folder_candidates = []
            root_folders_resp = requests.get(
                f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders?$select=id,displayName,parentFolderId",
                headers=headers,
                timeout=30,
            )
            if root_folders_resp.status_code >= 400:
                print(f"[DV EMAIL] Root folder query failed status={root_folders_resp.status_code} body={root_folders_resp.text[:800]}")
            root_folders_resp.raise_for_status()
            folder_candidates.extend(root_folders_resp.json().get("value", []))

            inbox_children_resp = requests.get(
                f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders/inbox/childFolders?$select=id,displayName,parentFolderId",
                headers=headers,
                timeout=30,
            )
            if inbox_children_resp.status_code >= 400:
                print(f"[DV EMAIL] Inbox child folder query failed status={inbox_children_resp.status_code} body={inbox_children_resp.text[:800]}")
            inbox_children_resp.raise_for_status()
            folder_candidates.extend(inbox_children_resp.json().get("value", []))

            folder_id = None
            for f in folder_candidates:
                if (f.get("displayName") or "").strip().lower() == processed_folder.lower():
                    folder_id = f.get("id")
                    break
            if not folder_id:
                names = sorted({(f.get("displayName") or "").strip() for f in folder_candidates if f.get("displayName")})
                print(f"[DV EMAIL] Available folder names sample: {names[:30]}")
                raise RuntimeError(f"Processed folder '{processed_folder}' not found in mailbox {mailbox}.")

            message_sources = [(message, False) for message in messages]
            processed_total = 0
            processed_batch_count = 0
            if include_processed:
                processed_messages = []
                processed_url = (
                    f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders/{folder_id}/messages"
                    "?$top=200"
                    "&$select=id,subject,body,receivedDateTime,from,conversationId"
                    "&$filter=startsWith(subject,'DV Order')"
                )
                while processed_url:
                    processed_resp = requests.get(processed_url, headers=headers, timeout=30)
                    processed_resp.raise_for_status()
                    processed_page = processed_resp.json()
                    processed_messages.extend(processed_page.get("value", []))
                    processed_url = processed_page.get("@odata.nextLink")
                processed_total = len(processed_messages)
                start = max(0, int(processed_offset or 0))
                processed_batch = select_processed_dv_email_batch(
                    processed_messages,
                    limit=processed_limit,
                    offset=start,
                )
                processed_batch_count = len(processed_batch)
                message_sources.extend((message, True) for message in processed_batch)
                print(
                    "[DV EMAIL] Processed-folder backfill candidates found: "
                    f"total={processed_total}, offset={start}, batch={processed_batch_count}"
                )

            ingested = 0
            backfilled = 0
            already_linked = 0
            without_attachment = 0
            moved = 0
            skipped_no_fields = 0
            failed = 0
            errors = []
            for message, already_processed in message_sources:
                message_id = message.get("id")
                subject = message.get("subject") or ""
                print(f"[DV EMAIL] Processing message id={message_id} subject={subject!r}")
                body_content = (message.get("body") or {}).get("content") or ""
                rows = re.findall(
                    r"<tr[^>]*>\s*<t[dh][^>]*>(.*?)</t[dh]>\s*<t[dh][^>]*>(.*?)</t[dh]>\s*</tr>",
                    body_content,
                    flags=re.IGNORECASE | re.DOTALL,
                )
                entry_details = {}
                for k, v in rows:
                    key = re.sub(r"<[^>]+>", "", k or "").strip()
                    val = re.sub(r"<[^>]+>", "", v or "").strip()
                    if key:
                        entry_details[key] = val
                if not entry_details:
                    body_text = re.sub(r"<[^>]+>", "\n", body_content or "")
                    for line in body_text.splitlines():
                        text_line = re.sub(r"\s+", " ", line or "").strip()
                        if not text_line or ":" not in text_line:
                            continue
                        left, right = text_line.split(":", 1)
                        k = left.strip()
                        v = right.strip()
                        if k and v:
                            entry_details[k] = v

                payload = {
                    "subject": subject,
                    "entry_details": entry_details,
                    "source_message_id": message_id,
                    "source_attachment_id": "",
                    "mailbox": mailbox,
                }
                if not entry_details:
                    skipped_no_fields += 1
                    print(f"[DV EMAIL] Skipped message id={message_id}: no entry_details parsed from HTML body.")
                    continue
                try:
                    case_number = _dv_email_field(entry_details, "Case Number", "Warrant Case Number")
                    respondent_name = _dv_email_field(entry_details, "Respondent Name")
                    source_record = find_dv_email_record_by_message_id(message_id)
                    duplicate = source_record or find_duplicate_dv_pdf_record(
                        case_number, respondent_name
                    )
                    if duplicate and duplicate.get("pdf_download"):
                        already_linked += 1
                        print(
                            f"[DV EMAIL] Existing PDF link found for message id={message_id}; "
                            "no attachment backfill needed."
                        )
                    else:
                        attachment, file_bytes = get_graph_dv_order_pdf(
                            headers, mailbox, message_id
                        )
                        blob_name = ""
                        if attachment:
                            blob_name = upload_dv_order_email_pdf(
                                file_bytes,
                                case_number,
                                message_id,
                                attachment.get("name") or "dv-order.pdf",
                            )
                            payload.update({
                                "source_attachment_id": attachment.get("id") or "",
                                "original_filename": attachment.get("name") or "dv-order.pdf",
                                "blob_name": blob_name,
                                "pdf_download": f"/dv-pdf/file/{blob_name}",
                            })
                        else:
                            without_attachment += 1
                            print(f"[DV EMAIL] No PDF attachment on message id={message_id}; continuing normally.")

                        if duplicate:
                            if blob_name and attach_pdf_to_existing_dv_email_record(
                                case_number,
                                respondent_name,
                                blob_name,
                                record_id=(source_record or {}).get("record_id"),
                                message_id=message_id,
                                attachment_id=attachment.get("id") or "",
                            ):
                                backfilled += 1
                                print(f"[DV EMAIL] Backfilled PDF for message id={message_id}.")
                            elif blob_name:
                                already_linked += 1
                        else:
                            insert_dv_email_record_in_sql(payload)
                            ingested += 1

                    if not already_processed:
                        move_resp = requests.post(
                            f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/move",
                            headers={**headers, "Content-Type": "application/json"},
                            json={"destinationId": folder_id},
                            timeout=30,
                        )
                        move_resp.raise_for_status()
                        moved += 1
                        print(f"[DV EMAIL] Safely stored and moved message id={message_id}.")
                except Exception as msg_exc:
                    failed += 1
                    error_text = f"id={message_id}: {msg_exc}"
                    errors.append(error_text)
                    print(f"[DV EMAIL] Failed message {error_text}")

            summary = {
                "status": "ok",
                "source": "graph",
                "candidates": len(messages),
                "ingested": ingested,
                "backfilled": backfilled,
                "already_linked": already_linked,
                "without_attachment": without_attachment,
                "moved_to_processed": moved,
                "skipped_no_fields": skipped_no_fields,
                "failed": failed,
                "errors": errors[:10],
                "processed_candidates": processed_total,
                "processed_batch_count": processed_batch_count,
                "processed_offset": max(0, int(processed_offset or 0)),
            }
            print(f"[DV EMAIL] Summary: {summary}")
            return summary
        except Exception as graph_exc:
            error_text = str(graph_exc)
            print(f"[DV EMAIL] Graph ingest failed: {error_text}")
            return {"status": "failed", "source": "graph", "ingested": 0, "error": error_text}

    payloads_path = (os.getenv("DV_EMAIL_PAYLOADS_PATH") or "").strip()
    if not payloads_path:
        print("[DV EMAIL] Graph not configured and DV_EMAIL_PAYLOADS_PATH missing; skipping.")
        return {"status": "skipped", "reason": "DV_EMAIL_PAYLOADS_PATH not configured", "ingested": 0}
    if not os.path.exists(payloads_path):
        print(f"[DV EMAIL] Payload file not found at path={payloads_path}; skipping.")
        return {"status": "skipped", "reason": f"Payload file not found: {payloads_path}", "ingested": 0}

    with open(payloads_path, "r", encoding="utf-8") as f:
        payloads = json.load(f)

    if isinstance(payloads, dict):
        payloads = [payloads]
    if not isinstance(payloads, list):
        raise RuntimeError("DV email payload file must contain a JSON object or array of objects.")

    ingested = 0
    for payload in payloads:
        insert_dv_email_record_in_sql(payload or {})
        ingested += 1
    print(f"[DV EMAIL] File mode ingest complete. ingested={ingested} path={payloads_path}")
    return {"status": "ok", "source": "file", "ingested": ingested, "path": payloads_path}


@app.route("/ingest-dv-orders", methods=["GET", "POST"])
def ingest_dv_orders_route():
    expected_key = (os.getenv("RETURNS_INGEST_KEY") or "").strip()
    supplied_key = (request.headers.get("X-Ingest-Key") or "").strip()
    if not expected_key:
        return jsonify({"error": "RETURNS_INGEST_KEY is not configured"}), 503
    if supplied_key != expected_key:
        return jsonify({"error": "Unauthorized"}), 401
    include_processed = (
        str(request.args.get("backfill_processed") or "").strip().lower()
        in {"1", "true", "yes"}
    )
    try:
        processed_limit = request.args.get("backfill_limit", type=int)
        processed_offset = request.args.get("backfill_offset", default=0, type=int)
        if processed_limit is not None and not 1 <= processed_limit <= 25:
            raise ValueError("backfill_limit must be between 1 and 25")
        if processed_offset is None or processed_offset < 0:
            raise ValueError("backfill_offset must be zero or greater")
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    result = ingest_dv_email_payloads_for_run(
        include_processed=include_processed,
        processed_limit=processed_limit,
        processed_offset=processed_offset,
        processed_only=include_processed,
    )
    status_code = 200 if result.get("status") in {"ok", "skipped"} else 500
    return jsonify(result), status_code


@app.route("/ingest-dv-email", methods=["POST"])
def ingest_dv_email():
    payload = parse_request_json_lenient(request)
    try:
        insert_dv_email_record_in_sql(payload)
    except Exception as exc:
        return jsonify({"status": "error", "error": str(exc)}), 400
    return jsonify({"status": "ok"}), 200


def upload_dv_service_attempt_pdf(file_bytes, case_number, message_id, filename):
    safe_filename = secure_filename(filename) or "service-attempt.pdf"
    case_key = normalize_case_number_for_blob(case_number)
    message_key = hashlib.sha256(str(message_id or "").encode("utf-8")).hexdigest()[:20]
    blob_name = f"{DV_SERVICE_ATTEMPT_FILES_PREFIX}/{case_key}/{message_key}_{safe_filename}"
    container = get_dv_files_container()
    blob = container.get_blob_client(blob_name)
    if not blob.exists():
        blob.upload_blob(
            file_bytes,
            overwrite=False,
            content_settings=ContentSettings(content_type="application/pdf"),
            metadata={"case_number": str(case_number)[:128], "original_filename": safe_filename[:200]},
        )
    return blob_name


def ingest_dv_service_attempt_emails_for_run():
    tenant_id = (os.getenv("MS_GRAPH_TENANT_ID") or "").strip()
    client_id = (os.getenv("MS_GRAPH_CLIENT_ID") or "").strip()
    client_secret = (os.getenv("MS_GRAPH_CLIENT_SECRET") or "").strip()
    mailbox = (os.getenv("DV_EMAIL_MAILBOX") or "sheriff.records@baltimorecitysheriff.gov").strip()
    processed_folder = (os.getenv("DV_EMAIL_PROCESSED_FOLDER") or "processed").strip()
    marker = DV_SERVICE_ATTEMPT_EMAIL_SUBJECT_MARKER
    if not (tenant_id and client_id and client_secret):
        return {"status": "skipped", "reason": "Microsoft Graph env vars not configured", "ingested": 0}

    try:
        token_response = requests.post(
            f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
            data={
                "client_id": client_id, "client_secret": client_secret,
                "scope": "https://graph.microsoft.com/.default", "grant_type": "client_credentials",
            },
            timeout=30,
        )
        token_response.raise_for_status()
        access_token = token_response.json().get("access_token")
        if not access_token:
            raise RuntimeError("Failed to obtain Graph API access token.")
        headers = {"Authorization": f"Bearer {access_token}", "Prefer": 'IdType="ImmutableId"'}
        processed_folder_id = get_graph_processed_folder_id(headers, mailbox, processed_folder)
        messages = []
        escaped_marker = marker.replace("'", "''")
        url = (
            f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders/inbox/messages"
            f"?$top=200&$select=id,subject,body,receivedDateTime&$filter=startsWith(subject,'{escaped_marker}')"
        )
        while url:
            response = requests.get(url, headers=headers, timeout=30)
            response.raise_for_status()
            page = response.json()
            messages.extend(page.get("value", []))
            url = page.get("@odata.nextLink")

        ingested = moved = unmatched = failed = 0
        errors = []
        for message in sorted(messages, key=lambda item: item.get("receivedDateTime") or ""):
            message_id = message.get("id")
            try:
                fields = parse_service_attempt_email_fields((message.get("body") or {}).get("content") or "")
                case_number = _service_attempt_field(fields, "CASE NUMBER")
                if not case_number:
                    subject_suffix = (message.get("subject") or "")[len(marker):]
                    case_number = subject_suffix.strip(" :-")
                if not normalize_dv_case_number(case_number):
                    raise RuntimeError("No case number found in email body or subject.")

                attachments_response = requests.get(
                    f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/attachments",
                    headers=headers,
                    timeout=30,
                )
                attachments_response.raise_for_status()
                pdf_attachments = [
                    item for item in attachments_response.json().get("value", [])
                    if str(item.get("name") or "").lower().endswith(".pdf")
                ]
                if not pdf_attachments:
                    raise RuntimeError("No PDF attachment found.")
                attachment = pdf_attachments[0]
                attachment_id = attachment.get("id")
                dedupe_key = service_attempt_dedupe_key(message_id, attachment_id)

                conn = get_conn()
                try:
                    ensure_dv_service_attempts_table(conn)
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT id FROM search.dv_service_attempts WHERE dedupe_key = ?",
                        dedupe_key,
                    )
                    existing = cur.fetchone()
                finally:
                    conn.close()

                if not existing:
                    content_bytes = attachment.get("contentBytes")
                    if not content_bytes:
                        attachment_response = requests.get(
                            f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/attachments/{attachment_id}",
                            headers=headers,
                            timeout=30,
                        )
                        attachment_response.raise_for_status()
                        attachment = attachment_response.json()
                        content_bytes = attachment.get("contentBytes")
                    if not content_bytes:
                        raise RuntimeError("PDF attachment content was unavailable from Microsoft Graph.")
                    file_bytes = base64.b64decode(content_bytes)
                    blob_name = upload_dv_service_attempt_pdf(
                        file_bytes, case_number, message_id, attachment.get("name") or "service-attempt.pdf"
                    )
                    conn = get_conn()
                    try:
                        matched_record_id = insert_dv_service_attempt(conn, {
                            "fields": fields, "case_number": case_number, "mailbox": mailbox,
                            "message_id": message_id, "attachment_id": attachment_id,
                            "original_filename": attachment.get("name") or "service-attempt.pdf",
                            "blob_name": blob_name, "email_received_at": message.get("receivedDateTime"),
                        })
                    finally:
                        conn.close()
                    ingested += 1
                    if not matched_record_id:
                        unmatched += 1

                move_response = requests.post(
                    f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/move",
                    headers={**headers, "Content-Type": "application/json"},
                    json={"destinationId": processed_folder_id},
                    timeout=30,
                )
                move_response.raise_for_status()
                moved += 1
            except Exception as exc:
                failed += 1
                errors.append(f"id={message_id}: {exc}")
                print(f"[DV SERVICE ATTEMPTS] Failed message id={message_id}: {exc}")

        result = {
            "status": "ok", "source": "graph", "candidates": len(messages), "ingested": ingested,
            "unmatched": unmatched, "moved_to_processed": moved, "failed": failed, "errors": errors[:10],
        }
        print(f"[DV SERVICE ATTEMPTS] Summary: {result}")
        return result
    except Exception as exc:
        print(f"[DV SERVICE ATTEMPTS] Ingest failed: {exc}")
        return {"status": "failed", "source": "graph", "ingested": 0, "error": str(exc)}



def ensure_civil_return_pdfs_table(conn):
    cur = conn.cursor()
    cur.execute("""
        IF OBJECT_ID('search.civil_return_pdfs', 'U') IS NULL
        BEGIN
            CREATE TABLE search.civil_return_pdfs (
                id INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
                record_id INT NULL,
                case_number NVARCHAR(100) NOT NULL,
                intake_date DATE NULL,
                mailbox NVARCHAR(320) NULL,
                message_id NVARCHAR(1000) NOT NULL,
                conversation_id NVARCHAR(1000) NULL,
                email_subject NVARCHAR(1000) NULL,
                email_from NVARCHAR(500) NULL,
                email_received_at DATETIME2 NULL,
                attachment_id NVARCHAR(1000) NOT NULL,
                original_filename NVARCHAR(500) NULL,
                blob_name NVARCHAR(1000) NOT NULL,
                content_type NVARCHAR(255) NULL,
                pdf_case_number NVARCHAR(100) NULL,
                pdf_intake_date DATE NULL,
                pdf_respondent_name NVARCHAR(500) NULL,
                pdf_service_disposition NVARCHAR(255) NULL,
                pdf_deputy NVARCHAR(500) NULL,
                parse_status NVARCHAR(50) NOT NULL DEFAULT ('matched'),
                parse_error NVARCHAR(MAX) NULL,
                source_json NVARCHAR(MAX) NULL,
                created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
        END
    """)
    cur.execute("""
        IF NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = 'IX_civil_return_pdfs_record_created'
              AND object_id = OBJECT_ID('search.civil_return_pdfs')
        )
        CREATE INDEX IX_civil_return_pdfs_record_created
            ON search.civil_return_pdfs(record_id, created_at DESC)
    """)
    cur.execute("""
        IF NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = 'IX_civil_return_pdfs_case_intake'
              AND object_id = OBJECT_ID('search.civil_return_pdfs')
        )
        CREATE INDEX IX_civil_return_pdfs_case_intake
            ON search.civil_return_pdfs(case_number, intake_date)
    """)
    for column_name, column_type in (
        ("source_system", "NVARCHAR(100) NULL"),
        ("source_document_id", "NVARCHAR(200) NULL"),
        ("source_submission_at", "DATETIME2 NULL"),
        ("source_download_url", "NVARCHAR(2000) NULL"),
    ):
        cur.execute(f"""
            IF COL_LENGTH('search.civil_return_pdfs', '{column_name}') IS NULL
                ALTER TABLE search.civil_return_pdfs
                ADD {column_name} {column_type}
        """)
    cur.execute("""
        IF NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = 'UX_civil_return_pdfs_source_document'
              AND object_id = OBJECT_ID('search.civil_return_pdfs')
        )
        CREATE UNIQUE INDEX UX_civil_return_pdfs_source_document
            ON search.civil_return_pdfs(source_system, source_document_id)
            WHERE source_system IS NOT NULL
              AND source_document_id IS NOT NULL
    """)
    cur.execute("""
        IF OBJECT_ID('search.civil_return_pdf_downloads', 'U') IS NULL
        BEGIN
            CREATE TABLE search.civil_return_pdf_downloads (
                id INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
                return_pdf_id INT NOT NULL,
                record_id INT NULL,
                downloaded_by_email NVARCHAR(320) NULL,
                download_route NVARCHAR(100) NULL,
                downloaded_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
        END
    """)
    cur.execute("""
        IF NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = 'IX_civil_return_pdf_downloads_return_pdf'
              AND object_id = OBJECT_ID('search.civil_return_pdf_downloads')
        )
        CREATE INDEX IX_civil_return_pdf_downloads_return_pdf
            ON search.civil_return_pdf_downloads(return_pdf_id, downloaded_at DESC)
    """)
    cur.execute("""
        IF OBJECT_ID('search.mdec_civil_sync_status', 'U') IS NULL
        BEGIN
            CREATE TABLE search.mdec_civil_sync_status (
                source_document_id NVARCHAR(200) NOT NULL PRIMARY KEY,
                case_number NVARCHAR(100) NULL,
                sync_status NVARCHAR(30) NOT NULL,
                matched_record_id INT NULL,
                matched_pdf_id INT NULL,
                attempt_count INT NOT NULL DEFAULT (0),
                last_attempt_at DATETIME2 NULL,
                next_retry_at DATETIME2 NULL,
                last_error NVARCHAR(2000) NULL,
                completed_at DATETIME2 NULL,
                updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
        END
    """)
    cur.execute("""
        IF NOT EXISTS (
            SELECT 1 FROM sys.indexes
            WHERE name = 'IX_mdec_civil_sync_retry'
              AND object_id = OBJECT_ID('search.mdec_civil_sync_status')
        )
        CREATE INDEX IX_mdec_civil_sync_retry
            ON search.mdec_civil_sync_status(sync_status, next_retry_at)
            INCLUDE (source_document_id, matched_record_id)
    """)
    conn.commit()


def normalize_case_number_for_match(value):
    return re.sub(r"[^A-Za-z0-9]+", "", str(value or "")).upper()


CIVIL_RETURN_CASE_NUMBER_RE = re.compile(
    r"\b([A-Z]-\d{2}-[A-Z]{2}-\d{2}-\d{6}|\d{2}-[A-Z]{1,3}-\d{2}-\d{6})\b",
    flags=re.IGNORECASE,
)


def extract_civil_return_case_number(text, fallback=""):
    match = CIVIL_RETURN_CASE_NUMBER_RE.search(str(text or ""))
    return (match.group(1).upper() if match else str(fallback or "")).strip()


def parse_graph_datetime(value):
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)
    except Exception:
        return None


def civil_return_email_cutoff_utc(now=None):
    """Return midnight yesterday in Baltimore, converted to UTC."""
    eastern = ZoneInfo("America/New_York")
    current = now or datetime.now(UTC)
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    yesterday = current.astimezone(eastern).date() - timedelta(days=1)
    local_midnight = datetime.combine(yesterday, datetime.min.time(), tzinfo=eastern)
    return local_midnight.astimezone(UTC)


def parse_civil_return_date(value):
    text = str(value or "").strip()
    if not text:
        return None
    iso_match = re.search(r"\b(20\d{2}-\d{2}-\d{2})", text)
    if iso_match:
        return iso_match.group(1)
    md_match = re.search(r"\b(\d{1,2})/(\d{1,2})/(20\d{2})\b", text)
    if md_match:
        month, day, year = md_match.groups()
        return f"{year}-{int(month):02d}-{int(day):02d}"
    return None


def extract_pdf_text_from_bytes(pdf_bytes):
    reader = PdfReader(io.BytesIO(pdf_bytes))
    pages = []
    for page in reader.pages:
        try:
            pages.append(page.extract_text() or "")
        except Exception:
            pages.append("")
    return "\n".join(pages)


def parse_civil_return_pdf(pdf_bytes, fallback_case_number=""):
    text = extract_pdf_text_from_bytes(pdf_bytes)
    compact = re.sub(r"\s+", " ", text or " ").strip()

    case_number = extract_civil_return_case_number(compact, fallback_case_number)

    intake_date = None
    intake_match = re.search(r"Intake\s+Date\s+([^\n]+)", text or "", flags=re.IGNORECASE)
    if intake_match:
        intake_date = parse_civil_return_date(intake_match.group(1))
    if not intake_date:
        all_dates = re.findall(r"\b20\d{2}-\d{2}-\d{2}\b|\b\d{1,2}/\d{1,2}/20\d{2}\b", compact)
        for raw_date in reversed(all_dates):
            parsed = parse_civil_return_date(raw_date)
            if parsed:
                intake_date = parsed
                break

    respondent_name = ""
    respondent_match = re.search(r"Respondent\s+([A-Z][A-Z .'\-]+?)(?:\s+Address\b|\n|$)", compact, flags=re.IGNORECASE)
    if respondent_match:
        respondent_name = re.sub(r"\s+", " ", respondent_match.group(1)).strip()

    service_disposition = ""
    service_match = re.search(
        r"Service\s+Disp(?:osition)?\s*:?\s*(Served|Non\s*[- ]?\s*Est)\b",
        compact,
        flags=re.IGNORECASE,
    )
    if service_match:
        service_disposition = re.sub(r"\s+", " ", service_match.group(1)).strip()
    elif re.search(
        r"\bI\s+attest\s+that\s+I\s+(?:personally\s+)?served\b",
        compact,
        flags=re.IGNORECASE,
    ):
        service_disposition = "Served"
    elif re.search(
        r"\b(?:unable\s+to\s+(?:make\s+)?service|non\s*[- ]?\s*est|not\s+served)\b",
        compact,
        flags=re.IGNORECASE,
    ):
        service_disposition = "Non Est"

    deputy = ""
    deputy_match = re.search(r"Deputy\s+Reporting\s+(.+?)(?:\s+Deputy\s+Sequence\b|\n|$)", compact, flags=re.IGNORECASE)
    if deputy_match:
        deputy = re.sub(r"\s+", " ", deputy_match.group(1)).strip()

    def between(label, following_labels):
        boundary = "|".join(re.escape(item) for item in following_labels)
        match = re.search(
            rf"{re.escape(label)}\s+(.+?)(?=\s+(?:{boundary})\b|$)",
            compact,
            flags=re.IGNORECASE,
        )
        return re.sub(r"\s+", " ", match.group(1)).strip() if match else ""

    document_type = between("Type", ["Date Issued", "Type of RFS", "Petitioner", "Respondent"])
    type_of_rfs = between("Type of RFS", ["Petitioner", "Respondent", "Address", "Date Attempted"])
    petitioner_name = between("Petitioner", ["Respondent", "Address", "Date Attempted"])
    service_address = between("Address", ["Date Attempted", "Service Disp", "Method of Service"])
    method_of_service = between("Method of Service", ["Signature", "Date Signed", "Deputy Reporting"])
    date_issued = parse_civil_return_date(between("Date Issued", ["Type of RFS", "Petitioner", "Respondent"]))
    attempt_date = parse_civil_return_date(between("Date Attempted", ["Service Disp", "Method of Service", "Signature"]))
    date_signed = parse_civil_return_date(between("Date Signed", ["Deputy Reporting", "Deputy Sequence", "Intake Date"]))
    if not date_signed:
        direct_date_signed = re.search(
            r"Date\s+Signed\s*:?\s*(\d{1,2}/\d{1,2}/20\d{2}|20\d{2}-\d{2}-\d{2})",
            compact,
            flags=re.IGNORECASE,
        )
        if direct_date_signed:
            date_signed = parse_civil_return_date(direct_date_signed.group(1))
    if not date_signed:
        reordered_date_signed = re.search(
            r"Date\s+Signed\b.{0,250}?(\d{1,2}/\d{1,2}/20\d{2}|20\d{2}-\d{2}-\d{2})",
            compact,
            flags=re.IGNORECASE,
        )
        if reordered_date_signed:
            date_signed = parse_civil_return_date(reordered_date_signed.group(1))
    return_sequence = between("Deputy Sequence", ["Intake Date", "Court Issue Date", "Court"])
    court_issue_date = parse_civil_return_date(between("Court Issue Date", ["Court"]))

    return {
        "text": text,
        "case_number": case_number,
        "intake_date": intake_date,
        "respondent_name": respondent_name,
        "service_disposition": service_disposition,
        "deputy": deputy,
        "document_type": document_type,
        "type_of_rfs": type_of_rfs,
        "petitioner_name": petitioner_name,
        "service_address": service_address,
        "method_of_service": method_of_service,
        "date_issued": date_issued,
        "attempt_date": attempt_date,
        "date_signed": date_signed,
        "return_sequence": return_sequence,
        "court_issue_date": court_issue_date,
    }


def build_return_email_payload(message, attachment, parsed_pdf, blob_name, mailbox):
    body = message.get("body") or {}
    entry_payload = parse_cognito_entry_details(body.get("content") or "")
    fallback_payload = {
        "case_number": parsed_pdf.get("case_number"),
        "document_type": parsed_pdf.get("document_type"),
        "type_of_rfs": parsed_pdf.get("type_of_rfs"),
        "petitioner_name": parsed_pdf.get("petitioner_name"),
        "respondent_name": parsed_pdf.get("respondent_name"),
        "service_address": parsed_pdf.get("service_address"),
        "attempt_date": parsed_pdf.get("attempt_date"),
        "service_disposition": parsed_pdf.get("service_disposition"),
        "method_of_service": parsed_pdf.get("method_of_service"),
        "date_signed": parsed_pdf.get("date_signed"),
        "member_reporting": parsed_pdf.get("deputy"),
        "return_sequence": parsed_pdf.get("return_sequence"),
        "intake_date": parsed_pdf.get("intake_date"),
        "court_issue_date": parsed_pdf.get("court_issue_date"),
    }
    for key, value in fallback_payload.items():
        if value and not entry_payload.get(key):
            entry_payload[key] = value
    # The generated return PDF is authoritative for core service details, but
    # its petitioner extraction can include adjacent fields. Keep the exact
    # Cognito PETITIONER value when available; the PDF remains a fallback above.
    for key in (
        "respondent_name",
        "service_address",
        "attempt_date",
        "service_disposition",
        "method_of_service",
        "date_signed",
        "member_reporting",
        "return_sequence",
    ):
        if parsed_pdf.get(key):
            entry_payload[key] = parsed_pdf[key]
    entry_payload["signature_value"] = "Captured"
    entry_payload.update({
        "blob_container": CIVIL_PAPERS_CONTAINER_NAME,
        "blob_name": blob_name,
        "original_filename": attachment.get("name") or "return.pdf",
        "content_type": attachment.get("contentType") or "application/pdf",
        "source_email_message_id": message.get("id"),
        "source_email_attachment_id": attachment.get("id"),
        "source_email_subject": message.get("subject"),
        "source_email_received_at": parse_graph_datetime(message.get("receivedDateTime")),
        "source_payload_json": {
            "mailbox": mailbox,
            "message": {key: value for key, value in message.items() if key != "body"},
            "entry_details": entry_payload.copy(),
        },
    })
    return normalize_return_payload(entry_payload)


def civil_priority_sql():
    return """
        CASE
            WHEN LOWER(COALESCE(administrative_status, service_disp, disposition, '')) LIKE '%served%'
             AND LOWER(COALESCE(administrative_status, service_disp, disposition, '')) NOT LIKE '%non est%'
             AND LOWER(COALESCE(administrative_status, service_disp, disposition, '')) NOT LIKE '%not served%'
             AND LOWER(COALESCE(administrative_status, service_disp, disposition, '')) NOT LIKE '%unserved%'
                THEN 0
            WHEN LOWER(COALESCE(administrative_status, service_disp, disposition, '')) LIKE '%non est%'
              OR LOWER(COALESCE(administrative_status, service_disp, disposition, '')) LIKE '%not served%'
              OR LOWER(COALESCE(administrative_status, service_disp, disposition, '')) LIKE '%unserved%'
                THEN 1
            WHEN LOWER(COALESCE(administrative_status, service_disp, disposition, '')) LIKE '%attempt%'
              OR LOWER(COALESCE(source_file, '')) = 'civil-paper-attempts'
                THEN 2
            WHEN LOWER(COALESCE(administrative_status, service_disp, disposition, '')) LIKE '%received%'
                THEN 3
            ELSE 4
        END
    """


def find_civil_return_record(cur, case_number, intake_date):
    if not case_number or not intake_date:
        return None
    normalized = normalize_case_number_for_match(case_number)
    cur.execute(f"""
        SELECT TOP 1 record_id
        FROM search.records
        WHERE LOWER(LTRIM(RTRIM(COALESCE(department, '')))) = 'civil papers'
          AND REPLACE(REPLACE(REPLACE(UPPER(COALESCE(case_number, '')), '-', ''), ' ', ''), '/', '') = ?
          AND CAST(intake_date AS date) BETWEEN DATEADD(day, -5, CAST(? AS date)) AND DATEADD(day, 5, CAST(? AS date))
        ORDER BY
          CASE WHEN CAST(intake_date AS date) = CAST(? AS date) THEN 0 ELSE 1 END,
          ABS(DATEDIFF(day, CAST(intake_date AS date), CAST(? AS date))),
          {civil_priority_sql()},
          COALESCE(date_time_served, date_time_attempted, prior_attempt_date, date_received, intake_date, issue_date, created_at) DESC,
          record_id DESC
    """, normalized, intake_date, intake_date, intake_date, intake_date)
    row = cur.fetchone()
    return int(row[0]) if row else None


def insert_civil_return_pdf_record(conn, payload):
    ensure_civil_return_pdfs_table(conn)
    cur = conn.cursor()
    cur.execute("""
        SELECT id FROM search.civil_return_pdfs
        WHERE message_id = ? AND attachment_id = ?
    """, payload["message_id"], payload["attachment_id"])
    existing = cur.fetchone()
    if existing:
        return int(existing[0]), False

    cur.execute("""
        INSERT INTO search.civil_return_pdfs (
            record_id, case_number, intake_date, mailbox, message_id, conversation_id,
            email_subject, email_from, email_received_at, attachment_id, original_filename,
            blob_name, content_type, pdf_case_number, pdf_intake_date, pdf_respondent_name,
            pdf_service_disposition, pdf_deputy, parse_status, parse_error, source_json
        )
        OUTPUT INSERTED.id
        VALUES (?, ?, CAST(? AS date), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS date), ?, ?, ?, ?, ?, ?)
    """,
        payload.get("record_id"),
        payload.get("case_number"),
        payload.get("intake_date"),
        payload.get("mailbox"),
        payload.get("message_id"),
        payload.get("conversation_id"),
        payload.get("email_subject"),
        payload.get("email_from"),
        payload.get("email_received_at"),
        payload.get("attachment_id"),
        payload.get("original_filename"),
        payload.get("blob_name"),
        payload.get("content_type"),
        payload.get("pdf_case_number"),
        payload.get("pdf_intake_date"),
        payload.get("pdf_respondent_name"),
        payload.get("pdf_service_disposition"),
        payload.get("pdf_deputy"),
        payload.get("parse_status"),
        payload.get("parse_error"),
        json.dumps(payload.get("source_json") or {}, ensure_ascii=False),
    )
    new_id = int(cur.fetchone()[0])
    conn.commit()
    return new_id, True



def find_existing_civil_return_pdf_for_record(cur, record_id, case_number, intake_date, original_filename):
    if not record_id:
        return None
    cur.execute("""
        SELECT TOP 1 id, blob_name
        FROM search.civil_return_pdfs
        WHERE record_id = ?
          AND (
                LOWER(LTRIM(RTRIM(COALESCE(original_filename, '')))) = LOWER(LTRIM(RTRIM(COALESCE(?, ''))))
             OR (
                    REPLACE(REPLACE(REPLACE(UPPER(COALESCE(case_number, '')), '-', ''), ' ', ''), '/', '') = ?
                AND (CAST(intake_date AS date) = CAST(? AS date) OR ? IS NULL)
                )
          )
        ORDER BY email_received_at DESC, created_at DESC, id DESC
    """,
        int(record_id),
        original_filename or "",
        normalize_case_number_for_match(case_number),
        intake_date,
        intake_date,
    )
    row = cur.fetchone()
    if not row:
        return None
    return {"id": int(row[0]), "blob_name": row[1]}


def mark_civil_record_return_pdf_comment(conn, record_id):
    if not record_id:
        return
    cur = conn.cursor()
    cur.execute("""
        UPDATE search.records
        SET notes = CASE
            WHEN notes IS NULL OR LTRIM(RTRIM(notes)) = '' THEN 'Return PDF'
            WHEN LOWER(notes) NOT LIKE '%return pdf%' THEN CONCAT(notes, '; Return PDF')
            ELSE notes
        END
        WHERE record_id = ?
    """, int(record_id))
    conn.commit()


def upload_civil_return_pdf_to_blob(
    case_number,
    message_id,
    attachment_id,
    filename,
    pdf_bytes,
    content_type="application/pdf",
    service_disposition="",
):
    safe_filename = secure_filename(filename or "return.pdf") or "return.pdf"
    case_key = normalize_case_number_for_blob(case_number)
    message_key = re.sub(r"[^A-Za-z0-9._-]+", "_", str(message_id or uuid.uuid4().hex))[:80].strip("._-")
    attachment_key = re.sub(r"[^A-Za-z0-9._-]+", "_", str(attachment_id or uuid.uuid4().hex))[:80].strip("._-")
    disposition_key = "served" if normalize_service_disposition(service_disposition) == "Served" else "non-est"
    blob_name = (
        f"{CIVIL_RETURN_FILES_PREFIX}/{disposition_key}/{case_key}/"
        f"{message_key}_{attachment_key}_{safe_filename}"
    )
    container = get_civil_files_container()
    blob_client = container.get_blob_client(blob_name)
    if blob_client.exists():
        print(f"[CIVIL RETURN EMAIL] Return PDF blob already exists; reusing blob={blob_name}")
        return blob_name

    blob_client.upload_blob(
        io.BytesIO(pdf_bytes),
        overwrite=False,
        content_settings=ContentSettings(content_type=content_type or "application/pdf"),
        metadata={
            "case_number": str(case_number or "")[:128],
            "original_filename": safe_filename[:200],
            "source": "sheriff_return_email",
        },
    )
    return blob_name


def get_graph_processed_folder_id(headers, mailbox, processed_folder):
    folder_candidates = []
    for url in (
        f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders?$select=id,displayName,parentFolderId",
        f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders/inbox/childFolders?$select=id,displayName,parentFolderId",
    ):
        resp = requests.get(url, headers=headers, timeout=30)
        if resp.status_code >= 400:
            print(f"[CIVIL RETURN EMAIL] Folder query failed status={resp.status_code} body={resp.text[:800]}")
        resp.raise_for_status()
        folder_candidates.extend(resp.json().get("value", []))
    for folder in folder_candidates:
        if (folder.get("displayName") or "").strip().lower() == processed_folder.lower():
            return folder.get("id")
    names = sorted({(f.get("displayName") or "").strip() for f in folder_candidates if f.get("displayName")})
    raise RuntimeError(f"Processed folder '{processed_folder}' not found in mailbox {mailbox}. Available sample: {names[:30]}")


def ingest_civil_return_email_payloads_for_run(source_folder="inbox", move_to_processed=True):
    if not CIVIL_RETURN_INGEST_LOCK.acquire(blocking=False):
        return {"status": "skipped", "reason": "Return email ingest is already running", "ingested": 0}
    try:
        return _ingest_civil_return_email_payloads_for_run(source_folder, move_to_processed)
    finally:
        CIVIL_RETURN_INGEST_LOCK.release()


def _ingest_civil_return_email_payloads_for_run(source_folder="inbox", move_to_processed=True):
    tenant_id = (os.getenv("MS_GRAPH_TENANT_ID") or "").strip()
    client_id = (os.getenv("MS_GRAPH_CLIENT_ID") or "").strip()
    client_secret = (os.getenv("MS_GRAPH_CLIENT_SECRET") or "").strip()
    mailbox = (os.getenv("DV_EMAIL_MAILBOX") or "sheriff.records@baltimorecitysheriff.gov").strip()
    processed_folder = (os.getenv("DV_EMAIL_PROCESSED_FOLDER") or "processed").strip()
    subject_marker = CIVIL_RETURN_EMAIL_SUBJECT_MARKER

    print(
        f"[CIVIL RETURN EMAIL] Starting ingest. mailbox={mailbox}, marker={subject_marker!r}, "
        f"processed_folder={processed_folder}, graph_configured={bool(tenant_id and client_id and client_secret)}"
    )
    if not (tenant_id and client_id and client_secret):
        return {"status": "skipped", "reason": "Microsoft Graph env vars not configured", "ingested": 0}

    try:
        token_resp = requests.post(
            f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "scope": "https://graph.microsoft.com/.default",
                "grant_type": "client_credentials",
            },
            timeout=30,
        )
        if token_resp.status_code >= 400:
            print(f"[CIVIL RETURN EMAIL] Token request failed status={token_resp.status_code} body={token_resp.text[:800]}")
        token_resp.raise_for_status()
        access_token = token_resp.json().get("access_token")
        if not access_token:
            raise RuntimeError("Failed to obtain Graph API access token.")

        headers = {"Authorization": f"Bearer {access_token}"}
        processed_folder_id = get_graph_processed_folder_id(headers, mailbox, processed_folder)
        source_folder_name = str(source_folder or "inbox").strip().lower()
        source_folder_path = "inbox" if source_folder_name == "inbox" else processed_folder_id
        messages = []
        email_cutoff_utc = civil_return_email_cutoff_utc()
        cutoff_graph = email_cutoff_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        messages_url = (
            f"https://graph.microsoft.com/v1.0/users/{mailbox}/mailFolders/{source_folder_path}/messages"
            "?$top=200"
            "&$select=id,subject,receivedDateTime,from,conversationId,hasAttachments,body"
            f"&$filter=receivedDateTime%20ge%20{cutoff_graph}"
        )
        while messages_url:
            msg_resp = requests.get(messages_url, headers=headers, timeout=30)
            if msg_resp.status_code >= 400:
                print(f"[CIVIL RETURN EMAIL] Message query failed status={msg_resp.status_code} body={msg_resp.text[:800]}")
            msg_resp.raise_for_status()
            data = msg_resp.json()
            messages.extend(data.get("value", []))
            messages_url = data.get("@odata.nextLink")

        candidates = [
            m for m in messages
            if subject_marker.lower() in (m.get("subject") or "").lower()
            and (parse_graph_datetime(m.get("receivedDateTime")) or datetime.min) >= email_cutoff_utc.replace(tzinfo=None)
        ]
        candidates.sort(key=lambda m: m.get("receivedDateTime") or "")
        print(
            f"[CIVIL RETURN EMAIL] Return candidates found since {cutoff_graph}: {len(candidates)}"
        )

        conn = get_conn()
        ensure_civil_return_pdfs_table(conn)
        ensure_returns_tables(conn)
        inserted = 0
        returns_inserted = 0
        returns_updated = 0
        duplicates = 0
        unmatched = 0
        failed = 0
        moved = 0
        errors = []
        try:
            cur = conn.cursor()
            for message in candidates:
                message_id = message.get("id") or ""
                subject = message.get("subject") or ""
                subject_case_number = extract_civil_return_case_number(subject)
                try:
                    att_resp = requests.get(
                        f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/attachments",
                        headers=headers,
                        timeout=30,
                    )
                    if att_resp.status_code >= 400:
                        print(f"[CIVIL RETURN EMAIL] Attachment query failed status={att_resp.status_code} body={att_resp.text[:800]}")
                    att_resp.raise_for_status()
                    attachments = att_resp.json().get("value", [])
                    pdf_attachments = [
                        a for a in attachments
                        if str(a.get("name") or "").lower().endswith(".pdf")
                        or str(a.get("contentType") or "").lower() == "application/pdf"
                    ]
                    if not pdf_attachments:
                        print(f"[CIVIL RETURN EMAIL] No PDF attachments for message id={message_id}")
                        continue

                    message_processed = False
                    for attachment in pdf_attachments:
                        attachment_id = attachment.get("id") or ""
                        cur.execute(
                            "SELECT id, record_id, blob_name FROM search.civil_return_pdfs WHERE message_id = ? AND attachment_id = ?",
                            message_id,
                            attachment_id,
                        )
                        existing_message_attachment = cur.fetchone()
                        if existing_message_attachment:
                            duplicates += 1
                            mark_civil_record_return_pdf_comment(conn, existing_message_attachment[1])

                        content_b64 = attachment.get("contentBytes")
                        if not content_b64:
                            full_att_resp = requests.get(
                                f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/attachments/{attachment_id}",
                                headers=headers,
                                timeout=30,
                            )
                            full_att_resp.raise_for_status()
                            content_b64 = full_att_resp.json().get("contentBytes")
                        if not content_b64:
                            raise RuntimeError(f"Attachment {attachment_id} has no contentBytes")
                        pdf_bytes = base64.b64decode(content_b64)
                        parsed = parse_civil_return_pdf(pdf_bytes, fallback_case_number=subject_case_number)
                        match_record_id = find_civil_return_record(cur, parsed.get("case_number"), parsed.get("intake_date"))
                        parse_status = "matched" if match_record_id else "unmatched"
                        if not match_record_id:
                            unmatched += 1

                        attachment_name = attachment.get("name") or "return.pdf"
                        existing_record_pdf = find_existing_civil_return_pdf_for_record(
                            cur,
                            match_record_id,
                            parsed.get("case_number") or subject_case_number,
                            parsed.get("intake_date"),
                            attachment_name,
                        )
                        if existing_record_pdf:
                            duplicates += 1
                            mark_civil_record_return_pdf_comment(conn, match_record_id)
                            message_processed = True
                            return_payload = build_return_email_payload(
                                message,
                                attachment,
                                parsed,
                                existing_record_pdf["blob_name"],
                                mailbox,
                            )
                            _, return_was_inserted = upsert_return(conn, return_payload)
                            returns_inserted += int(return_was_inserted)
                            returns_updated += int(not return_was_inserted)
                            print(
                                f"[CIVIL RETURN EMAIL] Return PDF already linked to record_id={match_record_id}; "
                                f"existing_return_pdf_id={existing_record_pdf['id']}. Moving email without creating duplicate."
                            )
                            continue

                        blob_name = existing_message_attachment[2] if existing_message_attachment else None
                        if not blob_name:
                            blob_name = upload_civil_return_pdf_to_blob(
                                parsed.get("case_number") or subject_case_number,
                                message_id,
                                attachment_id,
                                attachment_name,
                                pdf_bytes,
                                attachment.get("contentType") or "application/pdf",
                                parsed.get("service_disposition"),
                            )
                        if existing_message_attachment:
                            return_payload = build_return_email_payload(message, attachment, parsed, blob_name, mailbox)
                            _, return_was_inserted = upsert_return(conn, return_payload)
                            returns_inserted += int(return_was_inserted)
                            returns_updated += int(not return_was_inserted)
                            message_processed = True
                            continue
                        _, was_inserted = insert_civil_return_pdf_record(conn, {
                            "record_id": match_record_id,
                            "case_number": parsed.get("case_number") or subject_case_number,
                            "intake_date": parsed.get("intake_date"),
                            "mailbox": mailbox,
                            "message_id": message_id,
                            "conversation_id": message.get("conversationId"),
                            "email_subject": subject,
                            "email_from": ((message.get("from") or {}).get("emailAddress") or {}).get("address"),
                            "email_received_at": parse_graph_datetime(message.get("receivedDateTime")),
                            "attachment_id": attachment_id,
                            "original_filename": attachment_name,
                            "blob_name": blob_name,
                            "content_type": attachment.get("contentType") or "application/pdf",
                            "pdf_case_number": parsed.get("case_number"),
                            "pdf_intake_date": parsed.get("intake_date"),
                            "pdf_respondent_name": parsed.get("respondent_name"),
                            "pdf_service_disposition": parsed.get("service_disposition"),
                            "pdf_deputy": parsed.get("deputy"),
                            "parse_status": parse_status,
                            "parse_error": None if match_record_id else "No Civil Papers record matched case_number and intake_date within 5 days.",
                            "source_json": {
                                "message": {k: v for k, v in message.items() if k != "body"},
                                "attachment": {k: v for k, v in attachment.items() if k != "contentBytes"},
                            },
                        })
                        if was_inserted:
                            inserted += 1
                            mark_civil_record_return_pdf_comment(conn, match_record_id)
                            message_processed = True
                        return_payload = build_return_email_payload(message, attachment, parsed, blob_name, mailbox)
                        _, return_was_inserted = upsert_return(conn, return_payload)
                        returns_inserted += int(return_was_inserted)
                        returns_updated += int(not return_was_inserted)
                        message_processed = True

                    if message_processed and move_to_processed and source_folder_name == "inbox":
                        move_resp = requests.post(
                            f"https://graph.microsoft.com/v1.0/users/{mailbox}/messages/{message_id}/move",
                            headers={**headers, "Content-Type": "application/json"},
                            json={"destinationId": processed_folder_id},
                            timeout=30,
                        )
                        move_resp.raise_for_status()
                        moved += 1
                        print(f"[CIVIL RETURN EMAIL] Processed and moved message id={message_id}.")
                except Exception as msg_exc:
                    failed += 1
                    error_text = f"id={message_id}: {msg_exc}"
                    errors.append(error_text)
                    print(f"[CIVIL RETURN EMAIL] Failed message {error_text}")
        finally:
            conn.close()

        summary = {
            "status": "ok",
            "source": "graph",
            "candidates": len(candidates),
            "ingested": inserted,
            "returns_inserted": returns_inserted,
            "returns_updated": returns_updated,
            "duplicates": duplicates,
            "unmatched": unmatched,
            "moved_to_processed": moved,
            "failed": failed,
            "errors": errors[:10],
        }
        print(f"[CIVIL RETURN EMAIL] Summary: {summary}")
        return summary
    except Exception as exc:
        error_text = str(exc)
        print(f"[CIVIL RETURN EMAIL] Graph ingest failed: {error_text}")
        return {"status": "failed", "source": "graph", "ingested": 0, "error": error_text}


def fetch_civil_return_pdf_history_for_records(record_ids, connection=None):
    ids = list(dict.fromkeys(int(rid) for rid in record_ids if rid))
    if not ids:
        return {}
    with _document_connection(connection) as conn:
        ensure_civil_return_pdfs_table(conn)
        cur = conn.cursor()
        rows = []
        columns = []
        for offset in range(0, len(ids), 1000):
            id_batch = ids[offset:offset + 1000]
            placeholders = ", ".join("?" for _ in id_batch)
            cur.execute(f"""
            WITH ranked_return_pdfs AS (
                SELECT
                    id, record_id, case_number, CONVERT(char(10), intake_date, 23) AS intake_date,
                    email_subject, email_from,
                    FORMAT(email_received_at AT TIME ZONE 'UTC' AT TIME ZONE 'Eastern Standard Time', 'yyyy-MM-dd h:mm tt') AS email_received_at,
                    CASE
                        WHEN return_pdf.source_system = 'mdec'
                         AND return_pdf.source_document_id LIKE 'combined:%'
                            THEN CONCAT('Civil Papers ', return_pdf.case_number, '.pdf')
                        ELSE original_filename
                    END AS original_filename,
                    blob_name, parse_status, created_at,
                    ROW_NUMBER() OVER (
                        PARTITION BY record_id, LOWER(LTRIM(RTRIM(COALESCE(original_filename, blob_name))))
                        ORDER BY email_received_at DESC, created_at DESC, id DESC
                    ) AS rn
                FROM search.civil_return_pdfs AS return_pdf
                WHERE record_id IN ({placeholders})
                  AND NOT (
                        return_pdf.source_system = 'mdec'
                    AND return_pdf.source_document_id NOT LIKE 'combined:%'
                    AND EXISTS (
                        SELECT 1
                        FROM search.civil_return_pdfs AS combined_pdf
                        WHERE combined_pdf.record_id = return_pdf.record_id
                          AND combined_pdf.source_system = 'mdec'
                          AND combined_pdf.source_document_id LIKE 'combined:%'
                    )
                  )
            )
            SELECT id, record_id, case_number, intake_date, email_subject, email_from,
                   email_received_at, original_filename, blob_name, parse_status, created_at
            FROM ranked_return_pdfs
            WHERE rn = 1
            ORDER BY email_received_at DESC, created_at DESC, id DESC
            """, *id_batch)
            rows.extend(cur.fetchall())
            if not columns:
                columns = [col[0] for col in cur.description]
        return_pdf_ids = list(dict.fromkeys(int(row[0]) for row in rows if row and row[0]))
        download_history = {}
        for offset in range(0, len(return_pdf_ids), 1000):
            download_id_batch = return_pdf_ids[offset:offset + 1000]
            download_placeholders = ", ".join("?" for _ in download_id_batch)
            cur.execute(f"""
                SELECT
                    return_pdf_id,
                    downloaded_by_email,
                    download_route,
                    FORMAT(downloaded_at AT TIME ZONE 'UTC' AT TIME ZONE 'Eastern Standard Time', 'yyyy-MM-dd h:mm tt') AS downloaded_at
                FROM search.civil_return_pdf_downloads
                WHERE return_pdf_id IN ({download_placeholders})
                ORDER BY downloaded_at DESC, id DESC
            """, *download_id_batch)
            for download_row in cur.fetchall():
                return_pdf_id, downloaded_by_email, download_route, downloaded_at = download_row
                download_history.setdefault(int(return_pdf_id), []).append({
                    "downloaded_by_email": downloaded_by_email,
                    "download_route": download_route,
                    "downloaded_at": downloaded_at,
                })
    history = {}
    for row in rows:
        item = dict(zip(columns, row))
        rid = item.get("record_id")
        item["download_url"] = f"/civil-papers/return-pdfs/{item.get('id')}/download"
        item["download_history"] = download_history.get(int(item.get("id")), [])
        history.setdefault(rid, []).append(item)
    return history


def enrich_civil_return_pdf_history(records, connection=None):
    civil_records = [r for r in records if str(r.get("department") or "").lower() == "civil papers"]
    history_by_record = fetch_civil_return_pdf_history_for_records([r.get("record_id") for r in civil_records], connection)
    for row in civil_records:
        history = history_by_record.get(row.get("record_id"), [])
        row["return_pdf_history"] = history
        row["has_return_pdf"] = bool(history)
        row["return_pdf_count"] = len(history)
        row["return_pdf_download"] = history[0]["download_url"] if history else ""
    return records

def filter_dv_pdf_records(records, filters):
    query = (filters.get("query") or "").strip().lower()
    case_number = normalize_dv_case_number(filters.get("case_number"))
    date_start = (filters.get("date_start") or "").strip()
    date_end = (filters.get("date_end") or "").strip()
    last_x_days = (filters.get("last_x_days") or "").strip()
    court_doc_type = (filters.get("court_document_type") or "").strip()
    if court_doc_type:
        return []
    admin_status_values = {
        str(value or "").strip().lower()
        for value in (filters.get("admin_status_values") or [])
        if str(value or "").strip()
    }
    address_tokens = re.findall(r"[A-Za-z0-9]+", str(filters.get("address") or "").lower())

    start_date = _dv_search_date(date_start)
    end_date = _dv_search_date(date_end)
    last_x_cutoff = None
    if last_x_days:
        try:
            last_x_cutoff = (datetime.now().date() - timedelta(days=int(last_x_days)))
        except ValueError:
            last_x_cutoff = None

    filtered = []
    for row in records:
        row_case = normalize_dv_case_number(row.get("case_number"))
        row_name = (row.get("respondent_name") or "").lower()
        issue_date = _dv_search_date(row.get("issue_date"))
        row_address = normalize_address_piece(row.get("reverse_geocode_output") or row.get("address"))
        if case_number and case_number not in row_case:
            continue
        if query and not all(token in row_name for token in name_search_tokens(query)):
            continue
        if address_tokens and not all(
            any(alternative in row_address.split() or alternative in row_address for alternative in ADDRESS_TOKEN_ALTERNATIVES.get(token, (token,)))
            for token in address_tokens
        ):
            continue
        if start_date and end_date:
            if not issue_date or issue_date < start_date or issue_date > end_date:
                continue
        if last_x_cutoff and (not issue_date or issue_date < last_x_cutoff):
            continue
        if admin_status_values and (row.get("order_disposition") or "").strip().lower() not in admin_status_values:
            continue
        filtered.append(row)
    return filtered


@app.route("/")
def home():
    if "user_id" not in session:
        return redirect("/login")
    _warm_search_pool()

    current_email = (session.get("email") or "").strip().lower()
    if not current_email:
        conn = get_conn()
        try:
            current_email = get_current_user_email(conn.cursor()).strip().lower()
            session["email"] = current_email
        finally:
            conn.close()

    if "logout_token" not in session:
        session["logout_token"] = uuid.uuid4().hex
    response = app.make_response(render_template(
        "index.html",
        logout_token=session["logout_token"],
        user_permission=get_current_permission(),
        returns_first=current_email == "chaunna.lane@baltimorecity.gov",
        latest_lt_file_date=get_latest_landlord_tenant_file_date_label(),
        court_doc_type_options=COURT_DOC_TYPE_OPTIONS,
        admin_status_options=get_admin_status_options(),
    ))
    response.cache_control.no_store = True
    return response


def add_public_civil_security_headers(response):
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; style-src 'unsafe-inline'; form-action 'self'; "
        "frame-ancestors 'none'; base-uri 'none'"
    )
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["X-Robots-Tag"] = "noindex, nofollow"
    return response


@app.route("/public/civil-papers")
def public_civil_papers():
    case_number = str(request.args.get("case_number") or "").strip()
    normalized_case = normalize_public_case_number(case_number)
    searched = bool(case_number)
    records = []
    error = ""

    if searched and not 8 <= len(normalized_case) <= 40:
        error = "Please enter a complete case number."
    elif searched:
        conn = None
        try:
            conn = get_conn()
            cur = conn.cursor()
            cur.execute(
                """
                SELECT TOP (50)
                    intake_date,
                    case_number,
                    court_document_type,
                    court_issued_date,
                    administrative_status,
                    CASE
                        WHEN CHARINDEX(' at ', COALESCE(served_by, '')) > 0
                        THEN LTRIM(SUBSTRING(
                            served_by,
                            CHARINDEX(' at ', served_by) + 4,
                            LEN(served_by)
                        ))
                        ELSE NULL
                    END AS served_on
                FROM search.public_civil_papers
                WHERE REPLACE(REPLACE(REPLACE(REPLACE(
                    UPPER(COALESCE(case_number, '')), '-', ''), ' ', ''), '/', ''), '.', '') = ?
                ORDER BY intake_date DESC, court_issued_date DESC
                """,
                normalized_case,
            )
            records = [
                public_civil_record(dict(zip(PUBLIC_CIVIL_FIELDS, row)))
                for row in cur.fetchall()
            ]
        except Exception:
            app.logger.exception("Public Civil Papers search failed")
            error = "Unable to complete the search. Please try again later."
        finally:
            if conn is not None:
                conn.close()

    response = app.make_response(
        render_template(
            "public_civil_papers.html",
            case_number=case_number,
            searched=searched,
            records=records,
            error=error,
        )
    )
    return add_public_civil_security_headers(response)


@app.route("/change-password", methods=["GET","POST"])
def change_password():
    if "user_id" not in session:
        return redirect("/login")

    if request.method == "GET":
        return '''
        <form method="post">
            New password: <input name="pw1" type="password"><br>
            Confirm: <input name="pw2" type="password"><br>
            <button type="submit">Set Password</button>
        </form>
        '''

    pw1 = request.form["pw1"]
    pw2 = request.form["pw2"]

    if pw1 != pw2:
        return "Passwords do not match"

    conn = get_conn()
    cur = conn.cursor()

   

  

    cur.execute("""
        UPDATE search.users
        SET password_hash = ?, must_change_password = 0
        WHERE user_id = ?
    """, pw1, session["user_id"])

    conn.commit()

    return redirect("/")

# ============================================================
# NORMALIZATION HELPERS
# ============================================================

def date_only(series):
    return pd.to_datetime(series, errors="coerce").dt.date.astype(str).replace("NaT", "")

def normalize_col(col: str) -> str:
    col = col.lower().strip()
    return re.sub(r"[^a-z0-9 ]", "", col)


def detect_encoding(blob_bytes: bytes) -> str:
    result = chardet.detect(blob_bytes)
    return result.get("encoding") or "utf-8"


def clean_str(s):
    if s is None:
        return ""
    s = str(s).lower().strip()
    for p in string.punctuation:
        s = s.replace(p, "")
    s = re.sub(r"\s+", "", s)
    return s
#test
 
def fuzzy_match(a, b, threshold=0.75):
    if not a or not b:
        return False
    return SequenceMatcher(None, a, b).ratio() >= threshold


# ============================================================
# COLUMN MAP
# ============================================================

COLUMN_MAP = {
    "name": [
        "civil respondent",
        "tenant defendant or respondent name",
        "respondent name",
        "defendant name",
        "tenant name",
        "name",
    ],
    "address": [
        "tenant defendant or respondent address",
        "address addressaddress",
        "respondent address",
        "address",
        "street address",
    ],
    "case number": [
        "case number",
        "casenumber",
        "case_number",
    ],
    "court document type": [
        "court document type",
        "document type",
        "doctype",
        "doc type",
    ],
    "hearing date": [
        "hearing date",
        "hearingdate",
        "court issued date",
        "trial date",
        "court date",
        "arrival"
    ],
    "intake date": [
        "intake date",
        "intakedate",
        "intake_date",
        "entry date",
        "filed date",
        "date",
    ],
    "current disposition": [
        "current disposition",
        "adminstrative status",
        "administrative status",
        
        
        "civil process service disposition",
        "eviction disposition",
    ],
    "order type": [
        "order type",
        "ordertype",
        "court document type",
    ],
    "order status": [
        "order status",
        "orderstatus",
        "civil process service disposition",
    ],
}

# Flexible column resolver
def get_col(subdf: pd.DataFrame, logical_key: str):
    candidates = COLUMN_MAP.get(logical_key, [])
    cols = list(subdf.columns)

    # exact match
    for cand in candidates:
        if cand in cols:
            return cand

    # relaxed match
    for cand in candidates:
        for col in cols:
            if cand in col or col in cand:
                return col

    return None


# ============================================================
# FLASK + AZURE SETUP
# ============================================================




TABLE_DEFINITIONS = {
    "Warrants to Audit": {
        "department": "Active Warrants",
        "fields": [
            "full_name", "case_number", "issue_date", "date_of_birth",
            "sex", "race", "issuing_county", "disposition"
        ]
    },
    "Baltimore Jail Population": {
        "department": "Baltimore Jail Population",
        "fields": ["sid", "full_name", "date_of_birth", "facility"]
    },
    "BCSO Active Warrants": {
        "department": "BCSO_ACTIVE_WARRANTS",
        "fields": [
            "issuing_county", "case_number", "issuing_judge", "warrant_id_number", "warrant_type",
            "issue_date", "warrant_status", "full_name", "sid", "date_of_birth",
            "race", "sex", "address", "x", "y", "notes"
        ]
    },
    "Warrant of Restitution - MDEC": {
        "department": "WARRANT OF RESTITUTION - MDEC",
        "fields": ["full_name", "case_number", "address", "court_document_type", "intake_date", "disposition"]
    },
    "Field Services Department": {
        "department": "Field Services Department",
        "fields": ["full_name", "case_number", "address", "apt", "intake_date", "disposition", "notes"]
    },
    "Civil Papers": {
        "department": "CIVIL PAPERS",
        "fields": [
            "intake_date",
            "case_number",
            "court_document_type",
            "issue_date",
            "full_name",
            "address",
            "petitioner_name",
            "disposition",
            "served_by",
            "date_time_attempted",
            "notes",
        ],
    }
}

ALL_EDITABLE_COLUMNS = {
    "department", "source_file", "first_name", "last_name", "full_name", "date_of_birth", "sid",
    "case_number", "issuing_judge", "warrant_id_number", "warrant_type", "warrant_status", "issue_date", "intake_date",
    "address", "apt", "city", "state", "postal_code", "court_document_type", "disposition", "notes",
    "sex", "race", "issuing_county", "facility", "global_id", "petitioner_name", "served_by", "date_time_attempted", "x", "y"
}

DATE_FIELDS = {"date_of_birth", "issue_date", "intake_date"}
DATETIME_FIELDS = {"date_time_attempted"}

REQUIRED_FIELDS_BY_TABLE = {
    "BCSO Active Warrants": {"case_number", "warrant_type", "issue_date", "full_name", "warrant_status"}
}

EDITABLE_DEPARTMENTS = {
    "active warrants",
    "bcso_active_warrants",
    "bcso active warrants",
    "field services department",
    "field services department - civil intake",
    "field services department - civil survey",
    "field services department - warrants",
    "civil papers",
}


def normalize_department_name(value) -> str:
    text = str(value or "").strip().lower().replace("_", " ")
    return " ".join(text.split())


def records_has_columns(cur, column_names) -> bool:
    placeholders = ", ".join("?" for _ in column_names)
    cur.execute(
        f"""
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = 'search'
          AND TABLE_NAME = 'records'
          AND COLUMN_NAME IN ({placeholders})
        """,
        tuple(column_names),
    )
    found = {str(row[0]).strip().lower() for row in cur.fetchall()}
    return all(str(column).strip().lower() in found for column in column_names)


def records_has_xy_columns(cur) -> bool:
    return records_has_columns(cur, ["x", "y"])


def records_has_geocode_confidence_column(cur) -> bool:
    return records_has_columns(cur, ["geocode_confidence"])


def ensure_records_geocode_confidence_column(cur):
    cur.execute("""
        IF COL_LENGTH('search.records', 'geocode_confidence') IS NULL
        BEGIN
            ALTER TABLE search.records ADD geocode_confidence FLOAT NULL
        END
    """)


def upsert_set_value(set_parts, values, column_name, db_value):
    token = f"{column_name} = ?"
    try:
        idx = set_parts.index(token)
        values[idx] = db_value
    except ValueError:
        set_parts.append(token)
        values.append(db_value)


BCSO_EDIT_FIELD_LABELS = {
    "issuing_county": "Issuing County",
    "case_number": "Case Number",
    "issuing_judge": "Issuing Judge",
    "warrant_id_number": "Warrant ID Number",
    "warrant_type": "Warrant Type",
    "issue_date": "Issue Date",
    "warrant_status": "Warrant Status",
    "full_name": "Name",
    "sid": "SID",
    "date_of_birth": "Date of Birth",
    "race": "Race",
    "sex": "Sex",
    "address": "Address",
    "x": "X",
    "y": "Y",
    "notes": "Notes",
}


def get_current_user_email(cur):
    user_id = session.get("user_id")
    if not user_id:
        return "unknown user"

    cur.execute("SELECT email FROM search.users WHERE user_id = ?", user_id)
    row = cur.fetchone()
    if row and row[0]:
        return str(row[0]).strip()
    return f"user_id:{user_id}"


def record_civil_return_pdf_downloads(conn, return_pdf_ids, route_name):
    ids = [int(return_pdf_id) for return_pdf_id in return_pdf_ids if return_pdf_id]
    if not ids:
        return
    ensure_civil_return_pdfs_table(conn)
    cur = conn.cursor()
    downloaded_by_email = get_current_user_email(cur)
    placeholders = ", ".join("?" for _ in ids)
    cur.execute(f"""
        SELECT id, record_id
        FROM search.civil_return_pdfs
        WHERE id IN ({placeholders})
    """, *ids)
    rows = cur.fetchall()
    for return_pdf_id, record_id in rows:
        cur.execute("""
            INSERT INTO search.civil_return_pdf_downloads (
                return_pdf_id, record_id, downloaded_by_email, download_route
            )
            VALUES (?, ?, ?, ?)
        """, int(return_pdf_id), record_id, downloaded_by_email, route_name)
    conn.commit()


def format_edit_value(value):
    if value is None:
        return ""
    if isinstance(value, datetime):
        if value.hour == 0 and value.minute == 0 and value.second == 0 and value.microsecond == 0:
            return value.strftime("%Y-%m-%d")
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if hasattr(value, "isoformat") and not isinstance(value, str):
        try:
            return value.isoformat()
        except Exception:
            pass
    return str(value).strip()


def normalize_edit_value(value):
    return format_edit_value(value).strip()


def describe_edit_value(value):
    display = format_edit_value(value)
    return display if display else "empty"


def log_warrant_creation(cur, record_id, fields):
    creator = get_current_user_email(cur)
    issue_date = format_edit_value(fields.get("issue_date"))
    status = format_edit_value(fields.get("warrant_status"))
    summary = f"Original issue date: {issue_date}. Initial status: {status}."
    cur.execute(
        """
        INSERT INTO search.record_edits (
            record_id, edited_by_email, field_name, field_label,
            old_value, new_value, change_summary
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (record_id, creator, "record_created", "Warrant created", "", issue_date, summary),
    )


def fetch_record_edits(cur, record_id):
    cur.execute(
        """
        SELECT
            edit_id,
            record_id,
            FORMAT(
                edited_at_utc AT TIME ZONE 'UTC' AT TIME ZONE 'Eastern Standard Time',
                'yyyy-MM-dd hh:mm tt'
            ) AS edited_at_est,
            edited_by_email,
            field_name,
            field_label,
            old_value,
            new_value,
            change_summary
        FROM search.record_edits
        WHERE record_id = ?
        ORDER BY edited_at_utc DESC, edit_id DESC
        """,
        record_id,
    )
    columns = [col[0] for col in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]

CORS(app)

CONNECTION_STRING = os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
LATEST_LT_WITH_APT_BLOB_NAME = "latest_landlord_tenant_with_apt.csv"
EXPORT_CONTAINER_NAME = os.environ.get("EXPORT_CONTAINER_NAME", "fscsv")
EXPORTS_BLOB_PREFIX = os.environ.get("EXPORTS_BLOB_PREFIX", "exports")
DV_PDF_CSV_PATH = os.path.join("static", "uploads", "dv_pdf_records.csv")
DV_PDF_BLOB_CONTAINER = os.environ.get("DV_PDF_BLOB_CONTAINER", "dvcsv").strip() or "dvcsv"
DV_PDF_BLOB_PREFIX = os.environ.get("DV_PDF_BLOB_PREFIX", "dv_pdf").strip().strip("/") or "dv_pdf"
DV_PDF_CASE_FILES_PREFIX = f"{DV_PDF_BLOB_PREFIX}/case_files"
DV_PDF_EMAIL_FILES_PREFIX = f"{DV_PDF_BLOB_PREFIX}/email_orders"
DV_SERVICE_ATTEMPT_FILES_PREFIX = f"{DV_PDF_BLOB_PREFIX}/service_attempts"
DV_SERVICE_ATTEMPT_EMAIL_SUBJECT_MARKER = (
    os.environ.get(
        "DV_SERVICE_ATTEMPT_EMAIL_SUBJECT_MARKER",
        "Baltimore City Sheriff's Office Service Attempts",
    ).strip()
    or "Baltimore City Sheriff's Office Service Attempts"
)
DV_PDF_BLOB_SAS_MINUTES = int(os.environ.get("DV_PDF_BLOB_SAS_MINUTES", "30"))
DV_PDF_CSV_BLOB_NAME = (
    os.environ.get("DV_PDF_CSV_BLOB_NAME", f"{EXPORTS_BLOB_PREFIX}/dv_pdf_records.csv")
    .strip()
    .strip("/")
    or f"{EXPORTS_BLOB_PREFIX}/dv_pdf_records.csv"
)
ALLOWED_DV_PDF_EXTENSIONS = {".pdf"}
CIVIL_PAPERS_CONTAINER_NAME = "civilpapers"
CIVIL_RETURN_EMAIL_SUBJECT_MARKER = os.environ.get("CIVIL_RETURN_EMAIL_SUBJECT_MARKER", "Baltimore City Sheriff's Office Return").strip() or "Baltimore City Sheriff's Office Return"
CIVIL_RETURN_FILES_PREFIX = os.environ.get("CIVIL_RETURN_FILES_PREFIX", "return_pdfs").strip().strip("/") or "return_pdfs"
CIVIL_RETURN_INGEST_LOCK = threading.Lock()
WOR_FILES_CONTAINER_NAME = "warrantscsv"
WOR_FILES_PREFIX = "wor_files"


# Your actual containers:
CONTAINERS = {
    "dvcsv": "domestic violence department",
    "fscsv": "mixed",  # civil + warrants
    "warrantscsv": "warrants",
}
"""
# ============================================================
# LOAD ALL DATA FROM AZURE
# ============================================================

def load_all_data():
    all_dfs = []
   

    for container_name, dept_type in CONTAINERS.items():
        container = ContainerClient.from_connection_string(
            CONNECTION_STRING, container_name
        )

        for blob in container.list_blobs():
            
            
            name = blob.name.lower()
            

            if not name.endswith(".csv"):
                continue

            blob_bytes = container.download_blob(blob.name).readall()
            enc = detect_encoding(blob_bytes)

            df = pd.read_csv(
                pd.io.common.BytesIO(blob_bytes),
                encoding=enc,
                low_memory=False
            )

            df.columns = [normalize_col(c) for c in df.columns]
             
            
           
            
            # Department detection
            blob_name_lower = blob.name.lower()
            

            if "dv" in blob_name_lower:
                dept = "domestic violence department"
            elif "civil" in blob_name_lower and "intake" in blob_name_lower:
                dept = "field services department - civil intake"
            elif "civil" in blob_name_lower and "intake" not in blob_name_lower:
                dept = "field services department - civil survey"
            # SPECIAL WARRANTS (new section)
            elif "warrants_1.csv" in blob_name_lower:
                dept = "warrants"
            elif "warrant" in blob_name_lower and "intake" not in blob_name_lower:
                dept = "field services department - warrants"

            elif "warrant" in blob_name_lower or "rest" in blob_name_lower:
                dept = "field services department - warrants"

            
            #debug to see which dept the csvs are attached to
            print("ASSIGNED DEPT:", dept)   

            df["department"] = dept
            all_dfs.append(df)
            print("ASSIGNING:", blob.name, "FROM CONTAINER:", container_name, "→", dept)

    if not all_dfs:
        return pd.DataFrame()

    out = pd.concat(all_dfs, ignore_index=True)
    out["department"] = out["department"].astype(str).str.lower().str.strip()
    

    return out


df = load_all_data()
"""

# ============================================================
# DEPARTMENT FIELD BUILDERS
# ============================================================

def build_name(subdf, dept_norm):
    cols = list(subdf.columns)
    

    if dept_norm == "field services department - civil intake":
        priority = [
            "tenant defendant or respondent name",
            "civil respondent",
            
            "respondent name",
            
        ]

    elif dept_norm == "field services department - civil survey":
        priority = [
            "civil respondent",
            "respondent name",
            "tenant defendant or respondent name"
        ]
        
        

    elif dept_norm == "domestic violence department":
        priority = ["respondent name", "name"]

    elif dept_norm == "field services department - warrants":
        priority = [
            "tenant defendant or respondent name",
            "respondent name",
            "name",
        ]

    else:
        priority = ["name"]

    for p in priority:
        if p in cols:
            return subdf[p].astype(str)

    col = get_col(subdf, "name")
    return subdf[col].astype(str) if col else pd.Series([""] * len(subdf))


def build_address(subdf, dept_norm):
    cols = list(subdf.columns)

    if dept_norm == "field services department - civil intake":
        if "tenant defendant or respondent address" in cols:
            return subdf["tenant defendant or respondent address"].astype(str)
        if "address" in cols:
            return subdf["address"].astype(str)
    elif dept_norm == "field services department - civil survey":
        priority = [
            "address",]
        for cand in priority:
            if cand in cols:
                return subdf[cand].astype(str)
        return ""


    elif dept_norm == "domestic violence department":
        if "address addressaddress" in cols:
            return subdf["address addressaddress"].astype(str)
        if "respondent address" in cols:
            return subdf["respondent address"].astype(str)
        if "address" in cols:
            return subdf["address"].astype(str)
        
    elif dept_norm == "warrants":
        if "address" in cols:
            return subdf["address"].astype(str)
        return pd.Series([""] * len(subdf))


    col = get_col(subdf, "address")
    if col:
        return subdf[col].astype(str)

    if {"address", "city", "subregion"}.issubset(cols):
        return (
            subdf["address"].fillna("") + ", " +
            subdf["city"].fillna("") + ", " +
            subdf["subregion"].fillna("")
        ).astype(str)

    return pd.Series([""] * len(subdf))



def build_disposition(subdf, dept_norm):
    cols = list(subdf.columns)

    # --- CIVIL INTAKE ---
    if dept_norm == "field services department - civil intake":
        priority = [
            "administrative status",
            "current disposition",
        ]

    # --- CIVIL SURVEY ---
    elif dept_norm == "field services department - civil survey":
        priority = [
            "civil process service disposition",
        ]

    # --- WARRANTS ---
    elif dept_norm == "field services department - warrants":
        priority = [
            "adminstrative status",   # misspelled column in actual warrants CSV
        ]

    # --- DV (Domestic Violence) ---
    elif dept_norm == "domestic violence department":
        priority = [
            "order status",
        ]

    # --- DEFAULT (fallback) ---
    else:
        priority = [
            "current disposition",
        ]

    # Select the first matching column
    for cand in priority:
        if cand in cols:
            return subdf[cand]

    return pd.Series([""] * len(subdf), index=subdf.index)

# ============================================================
# TRANSFORM RAW DF → FRONTEND STRUCTURE
# ============================================================

def enforce_department_columns(df):
    out = {}

    for dept, subdf in df.groupby("department", dropna=False):
        dept_norm = dept.lower().strip()
        sub = subdf.copy()

        name_series = build_name(sub, dept_norm)
        addr_series = build_address(sub, dept_norm)

        case_col = get_col(sub, "case number")
        case_series = sub[case_col].astype(str) if case_col else ""
        

        intake_col = get_col(sub, "intake date")
        intake_series = date_only(sub[intake_col]) if intake_col else ""

        court_col = get_col(sub, "court document type")
        court_series = sub[court_col].astype(str) if court_col else ""
        #trying out new thing
        #disp_col = get_col(sub, "current disposition")
        #disp_series = sub[disp_col].astype(str) if disp_col else ""
        disp_series = build_disposition(sub, dept_norm).astype(str)

        if dept_norm == "domestic violence department":
            order_type_col = get_col(sub, "order type")
            order_type_series = sub[order_type_col].astype(str) if order_type_col else ""

            hearing_col = get_col(sub, "hearing date")
            hearing_series = date_only(sub[hearing_col]) if hearing_col else ""

            order_status_col = get_col(sub, "order status")
            order_status_series = (
                sub[order_status_col].astype(str) if order_status_col else ""
            )

            clean = pd.DataFrame({
                "Name": name_series,
                "Case Number": case_series,
                "Address": addr_series,
                "Order Type": order_type_series,
                "Hearing Date": hearing_series,
                "Order Status": order_status_series,
            })
        elif dept_norm == "warrants":
            
            first_col = get_col(sub, "first name")
            last_col = get_col(sub, "last name")

            if first_col and last_col:
                name_series = (
                    sub[first_col].fillna("").astype(str) + " " +
                    sub[last_col].fillna("").astype(str)
                ).str.strip()
            else:
                name_series = build_name(sub, dept_norm)

            sid_series = sub["sid"].astype(str) if "sid" in sub.columns else ""

            warrant_type_series = sub["warrant type"].astype(str) if "warrant type" in sub.columns else ""
            issue_date_series = date_only(sub["issue date"]) if "issue date" in sub.columns else ""
            warrant_status_series = sub["warrant status"].astype(str) if "warrant status" in sub.columns else ""

            

            clean = pd.DataFrame({
                "Name": name_series,
                "SID": sid_series,
                "Case Number": case_series,
                "Address": addr_series,
                "Warrant Type": warrant_type_series,
                "Issue Date": issue_date_series,
                "Warrant Status": warrant_status_series,
            })

        else:
            clean = pd.DataFrame({
                "Name": name_series,
                "Case Number": case_series,
                "Address": addr_series,
                "Court Document Type": court_series,
                "Intake Date": intake_series,
                "Current Disposition": disp_series,
            })
        

        clean = clean.fillna("")

        out[dept.title()] = clean.to_dict(orient="records")

    return out


"""
PROCESSED = enforce_department_columns(df)
print("\nCIVIL RECORDS:")
for rec in PROCESSED.get("Field Services Department - Civil Intake", []):
    print(rec)
    break  # print just first row
"""


@app.route("/table_definitions")
def table_definitions():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    _warm_search_pool()
    return jsonify(TABLE_DEFINITIONS)


@app.route("/downloads/latest-landlord-tenant-with-apt.csv")
def download_latest_landlord_tenant_with_apt():
    if "user_id" not in session:
        return redirect("/login")

    container = ContainerClient.from_connection_string(CONNECTION_STRING, "fscsv")
    blob = container.get_blob_client(LATEST_LT_WITH_APT_BLOB_NAME)
    if not blob.exists():
        return jsonify({"error": "Latest landlord/tenant file is not ready yet."}), 404

    data = blob.download_blob().readall()
    return send_file(
        pd.io.common.BytesIO(data),
        mimetype="text/csv",
        as_attachment=True,
        download_name=LATEST_LT_WITH_APT_BLOB_NAME,
    )


@app.route("/dv-pdf/upload", methods=["POST"])
def upload_dv_pdf():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401

    uploaded = request.files.get("pdf_file")
    if not uploaded or not uploaded.filename:
        return jsonify({"error": "Missing PDF file"}), 400

    ext = os.path.splitext(uploaded.filename)[1].lower()
    if ext not in ALLOWED_DV_PDF_EXTENSIONS:
        return jsonify({"error": "Only PDF files are supported"}), 400

    ensure_dv_pdf_storage()
    safe_name = secure_filename(uploaded.filename)
    suffix = os.path.splitext(safe_name)[1] or ".pdf"
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as temp_file:
            temp_path = temp_file.name
            uploaded.save(temp_file)
        extracted = extract_dv_pdf_data(temp_path)
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 500
    finally:
        if temp_path and os.path.exists(temp_path):
            os.remove(temp_path)

    if not extracted.get("case_number"):
        return jsonify({"error": "Unable to parse this PDF format. Case number not found."}), 422

    record = {
        "case_number": extracted.get("case_number", ""),
        "respondent_name": extracted.get("respondent_name", ""),
        "issue_date": extracted.get("issue_date", ""),
        "type": extracted.get("type", ""),
        "pdf_download": f"/dv-pdf/file/{extracted.get('blob_name', '')}",
        "uploaded_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S"),
    }

    wants_reissue = (request.form.get("add_as_reissue") or "").strip().lower() in {"1", "true", "yes"}
    duplicate = find_duplicate_dv_pdf_record(record["case_number"], record["respondent_name"])
    if duplicate and not wants_reissue:
        return jsonify({
            "status": "duplicate",
            "error": "Duplicate DV PDF detected (same case number and respondent name). Add as reissue?",
            "requires_confirmation": True,
            "existing_record": duplicate,
            "candidate_record": record,
        }), 409

    is_reissue = bool(duplicate)
    insert_dv_pdf_record_in_sql(record, is_reissue=is_reissue)
    sync_dv_pdf_csv_to_local_and_blob()
    return jsonify({"status": "success", "record": record, "is_reissue": bool(duplicate)})


def get_dv_pdf_blob_client(blob_name):
    if not CONNECTION_STRING:
        raise RuntimeError(
            "Missing AZURE_STORAGE_CONNECTION_STRING env var (required for DV PDF blob downloads)."
        )

    container = ContainerClient.from_connection_string(CONNECTION_STRING, DV_PDF_BLOB_CONTAINER)
    return container.get_blob_client(blob_name)


def get_dv_files_container():
    if not CONNECTION_STRING:
        raise RuntimeError("Missing AZURE_STORAGE_CONNECTION_STRING env var.")
    return ContainerClient.from_connection_string(CONNECTION_STRING, DV_PDF_BLOB_CONTAINER)


def normalize_case_number_for_blob(case_number: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", str(case_number or "").strip())
    cleaned = cleaned.strip("._-")
    return cleaned or "unknown_case"


def get_civil_files_container():
    if not CONNECTION_STRING:
        raise RuntimeError("Missing AZURE_STORAGE_CONNECTION_STRING env var.")
    return ContainerClient.from_connection_string(CONNECTION_STRING, CIVIL_PAPERS_CONTAINER_NAME)


def get_wor_files_container():
    if not CONNECTION_STRING:
        raise RuntimeError("Missing AZURE_STORAGE_CONNECTION_STRING env var.")
    return ContainerClient.from_connection_string(CONNECTION_STRING, WOR_FILES_CONTAINER_NAME)


@app.route("/wor/files/upload", methods=["POST"])
def upload_wor_file():
    uploaded = request.files.get("file")
    case_number = (request.form.get("case_number") or "").strip()
    record_id = (request.form.get("record_id") or "").strip()
    if not case_number or not record_id:
        return jsonify({"error": "Missing case number or record ID"}), 400
    if not uploaded or not uploaded.filename:
        return jsonify({"error": "No file selected"}), 400

    safe_filename = secure_filename(uploaded.filename) or f"file-{uuid.uuid4().hex}"
    case_key = normalize_case_number_for_blob(case_number)
    blob_name = f"{WOR_FILES_PREFIX}/{case_key}/{uuid.uuid4().hex}_{safe_filename}"
    try:
        container = get_wor_files_container()
        blob_client = container.get_blob_client(blob_name)
        blob_client.upload_blob(
            uploaded.stream,
            overwrite=False,
            content_settings=ContentSettings(content_type=uploaded.mimetype or "application/octet-stream"),
            metadata={"case_number": case_number[:128], "original_filename": safe_filename[:200], "record_id": record_id[:32]},
        )
    except Exception as exc:
        return jsonify({"error": f"Unable to upload file to blob storage: {exc}"}), 500

    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("UPDATE search.records SET blob_name = ? WHERE record_id = ?", (blob_name, int(record_id)))
        conn.commit()
    finally:
        conn.close()

    return jsonify({"ok": True, "blob_name": blob_name}), 201


@app.route("/wor/files/download")
def download_wor_file():
    record_id = (request.args.get("record_id") or "").strip()
    if not record_id:
        return jsonify({"error": "Missing record ID"}), 400
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT blob_name FROM search.records WHERE record_id = ?", (int(record_id),))
        row = cur.fetchone()
    finally:
        conn.close()
    blob_name = (row[0] if row else "") or ""
    if not blob_name:
        return jsonify({"error": "No file found for this record"}), 404

    try:
        container = get_wor_files_container()
        blob_client = container.get_blob_client(blob_name)
        data = blob_client.download_blob().readall()
        props = blob_client.get_blob_properties()
    except Exception as exc:
        return jsonify({"error": f"Unable to download file from blob storage: {exc}"}), 500

    filename = (props.metadata or {}).get("original_filename") or os.path.basename(blob_name)
    content_type = (props.content_settings.content_type if props.content_settings else None) or "application/octet-stream"
    return send_file(io.BytesIO(data), mimetype=content_type, as_attachment=True, download_name=filename)


@app.route("/civil-papers/files/upload", methods=["POST"])
def upload_civil_papers_file():
    uploaded = request.files.get("file")
    case_number = (request.form.get("case_number") or "").strip()
    record_id = (request.form.get("record_id") or "").strip()
    if not case_number:
        return jsonify({"error": "Missing case number"}), 400
    if not uploaded or not uploaded.filename:
        return jsonify({"error": "No file selected"}), 400

    safe_filename = secure_filename(uploaded.filename) or f"file-{uuid.uuid4().hex}"
    case_key = normalize_case_number_for_blob(case_number)
    blob_name = f"{case_key}/{uuid.uuid4().hex}_{safe_filename}"

    try:
        container = get_civil_files_container()
        blob_client = container.get_blob_client(blob_name)
        blob_client.upload_blob(
            uploaded.stream,
            overwrite=False,
            content_settings=ContentSettings(content_type=uploaded.mimetype or "application/octet-stream"),
            metadata={
                "case_number": case_number[:128],
                "original_filename": safe_filename[:200],
                "record_id": record_id[:32],
            },
        )
    except Exception as exc:
        return jsonify({"error": f"Unable to upload file to blob storage: {exc}"}), 500

    return jsonify({"ok": True, "blob_name": blob_name}), 201


def safe_return_download_filename(case_number):
    safe_case_number = re.sub(r'[\\/:*?"<>|]+', "_", str(case_number or "").strip())
    safe_case_number = safe_case_number or "Unknown Case"
    return f"Baltimore City Sheriff's Office Return - {safe_case_number}.pdf"


def send_civil_blob_collection(
    container,
    blob_names,
    zip_download_name,
    empty_message="No files found",
    single_download_name=None,
    download_names=None,
):
    download_names = download_names or {}
    unique_blob_names = []
    seen = set()
    for blob_name in blob_names:
        if blob_name and blob_name not in seen:
            seen.add(blob_name)
            unique_blob_names.append(blob_name)

    if not unique_blob_names:
        return jsonify({"error": empty_message}), 404

    if len(unique_blob_names) == 1:
        blob_name = unique_blob_names[0]
        try:
            blob_client = container.get_blob_client(blob_name)
            data = blob_client.download_blob().readall()
            props = blob_client.get_blob_properties()
        except Exception as exc:
            return jsonify({"error": f"Unable to download file from blob storage: {exc}"}), 500

        filename = single_download_name or download_names.get(blob_name) or (props.metadata or {}).get("original_filename") or os.path.basename(blob_name)
        content_type = (props.content_settings.content_type if props.content_settings else None) or "application/octet-stream"
        return send_file(
            io.BytesIO(data),
            mimetype=content_type,
            as_attachment=True,
            download_name=filename,
        )

    zip_buffer = io.BytesIO()
    try:
        with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zf:
            used_names = set()
            for blob_name in unique_blob_names:
                blob_client = container.get_blob_client(blob_name)
                data = blob_client.download_blob().readall()
                props = blob_client.get_blob_properties()
                filename = download_names.get(blob_name) or (props.metadata or {}).get("original_filename") or os.path.basename(blob_name)
                candidate = filename
                idx = 2
                while candidate in used_names:
                    stem, ext = os.path.splitext(filename)
                    candidate = f"{stem}_{idx}{ext}"
                    idx += 1
                used_names.add(candidate)
                zf.writestr(candidate, data)
    except Exception as exc:
        return jsonify({"error": f"Unable to create ZIP from blob files: {exc}"}), 500

    zip_buffer.seek(0)
    return send_file(
        zip_buffer,
        mimetype="application/zip",
        as_attachment=True,
        download_name=zip_download_name,
    )


@app.route("/civil-papers/return-pdfs/<int:return_pdf_id>/download")
def download_civil_return_pdf(return_pdf_id):
    conn = get_conn()
    try:
        ensure_civil_return_pdfs_table(conn)
        cur = conn.cursor()
        cur.execute("""
            SELECT blob_name
            FROM search.civil_return_pdfs
            WHERE id = ?
        """, return_pdf_id)
        row = cur.fetchone()
        if row and row[0]:
            record_civil_return_pdf_downloads(conn, [return_pdf_id], "return_pdf")
    finally:
        conn.close()
    if not row or not row[0]:
        return jsonify({"error": "Return PDF not found"}), 404
    container = get_civil_files_container()
    return send_civil_blob_collection(container, [row[0]], "return_pdf.pdf", "Return PDF not found")


@app.route("/civil-papers/files/download")
def download_civil_papers_files():
    case_number = (request.args.get("case_number") or "").strip()
    record_id = (request.args.get("record_id") or "").strip()
    if not case_number and not record_id:
        return jsonify({"error": "Missing case number or record ID"}), 400

    try:
        container = get_civil_files_container()
        blob_names = []
        download_names = {}
        case_key = normalize_case_number_for_blob(case_number) if case_number else "civil_papers"
        if case_number:
            prefix = f"{case_key}/"
            blob_names.extend(blob.name for blob in container.list_blobs(name_starts_with=prefix))
        if record_id:
            conn = get_conn()
            try:
                ensure_civil_return_pdfs_table(conn)
                cur = conn.cursor()
                cur.execute("""
                    WITH ranked_return_pdfs AS (
                        SELECT
                            id,
                            blob_name,
                            CASE
                                WHEN return_pdf.source_system = 'mdec'
                                 AND return_pdf.source_document_id LIKE 'combined:%'
                                    THEN CONCAT('Civil Papers ', return_pdf.case_number, '.pdf')
                                ELSE original_filename
                            END AS original_filename,
                            ROW_NUMBER() OVER (
                                PARTITION BY LOWER(LTRIM(RTRIM(COALESCE(original_filename, blob_name))))
                                ORDER BY email_received_at DESC, created_at DESC, id DESC
                            ) AS rn
                        FROM search.civil_return_pdfs AS return_pdf
                        WHERE record_id = ?
                          AND NOT (
                                return_pdf.source_system = 'mdec'
                            AND return_pdf.source_document_id NOT LIKE 'combined:%'
                            AND EXISTS (
                                SELECT 1
                                FROM search.civil_return_pdfs AS combined_pdf
                                WHERE combined_pdf.record_id = return_pdf.record_id
                                  AND combined_pdf.source_system = 'mdec'
                                  AND combined_pdf.source_document_id LIKE 'combined:%'
                            )
                          )
                    )
                    SELECT id, blob_name, original_filename
                    FROM ranked_return_pdfs
                    WHERE rn = 1
                """, int(record_id))
                return_rows = cur.fetchall()
                return_pdf_ids = [int(row[0]) for row in return_rows if row[0]]
                blob_names.extend(row[1] for row in return_rows if row[1])
                download_names.update({row[1]: row[2] for row in return_rows if row[1] and row[2]})
                record_civil_return_pdf_downloads(conn, return_pdf_ids, "record_files")
            finally:
                conn.close()
    except Exception as exc:
        return jsonify({"error": f"Unable to list files from blob storage: {exc}"}), 500

    return send_civil_blob_collection(
        container,
        blob_names,
        f"civil_papers_{case_key}_files.zip",
        "No files found for this record",
        download_names=download_names,
    )


@app.route("/dv-pdf/files/upload", methods=["POST"])
def upload_dv_case_file():
    uploaded = request.files.get("file")
    case_number = (request.form.get("case_number") or "").strip()
    record_id = (request.form.get("record_id") or "").strip()
    if not case_number:
        return jsonify({"error": "Missing case number"}), 400
    if not uploaded or not uploaded.filename:
        return jsonify({"error": "No file selected"}), 400

    safe_filename = secure_filename(uploaded.filename) or f"file-{uuid.uuid4().hex}"
    file_bytes = uploaded.read()
    if not file_bytes:
        return jsonify({"error": "Selected file is empty"}), 400

    case_key = normalize_case_number_for_blob(case_number)
    blob_name = f"{DV_PDF_CASE_FILES_PREFIX}/{case_key}/{uuid.uuid4().hex}_{safe_filename}"

    try:
        container = get_dv_files_container()
        blob_client = container.get_blob_client(blob_name)
        blob_client.upload_blob(
            file_bytes,
            overwrite=False,
            content_settings=ContentSettings(content_type=uploaded.mimetype or "application/octet-stream"),
            metadata={
                "case_number": case_number[:128],
                "original_filename": safe_filename[:200],
                "record_id": record_id[:32],
            },
        )
    except Exception as exc:
        return jsonify({"error": f"Unable to upload file to blob storage: {exc}"}), 500

    return jsonify({"ok": True, "blob_name": blob_name}), 201


@app.route("/dv-pdf/files/download")
def download_dv_case_files():
    if "user_id" not in session:
        return redirect("/login")
    case_number = (request.args.get("case_number") or "").strip()
    record_id = (request.args.get("record_id") or "").strip()
    if not case_number or not record_id.isdigit():
        return jsonify({"error": "Missing case number or DV PDF record ID"}), 400

    case_key = normalize_case_number_for_blob(case_number)
    prefix = f"{DV_PDF_CASE_FILES_PREFIX}/{case_key}/"

    try:
        container = get_dv_files_container()
        manual_blobs = []
        download_names = {}
        for blob in container.list_blobs(name_starts_with=prefix, include=["metadata"]):
            metadata = blob.metadata or {}
            if str(metadata.get("record_id") or "").strip() != record_id:
                continue
            manual_blobs.append(blob.name)
            if metadata.get("original_filename"):
                download_names[blob.name] = metadata["original_filename"]

        conn = get_conn()
        try:
            cur = conn.cursor()
            cur.execute(
                """
                SELECT case_number, blob_name
                FROM search.dv_pdf_records
                WHERE id = ?
                  AND REPLACE(REPLACE(UPPER(LTRIM(RTRIM(case_number))), '-', ''), ' ', '') = ?
                """,
                int(record_id),
                normalize_dv_case_number(case_number),
            )
            record = cur.fetchone()
            if not record:
                return jsonify({"error": "DV PDF record not found"}), 404

            ensure_dv_service_attempts_table(conn)
            reconcile_dv_service_attempts(conn)
            cur.execute(
                """
                SELECT blob_name, original_filename
                FROM search.dv_service_attempts
                WHERE dv_pdf_record_id = ? AND NULLIF(LTRIM(RTRIM(blob_name)), '') IS NOT NULL
                ORDER BY COALESCE(clear_at, arrival_at, email_received_at, created_at), id
                """,
                int(record_id),
            )
            attempt_rows = cur.fetchall()
        finally:
            conn.close()

        blob_names = []
        if record[1]:
            blob_names.append(record[1])
        blob_names.extend(manual_blobs)
        for attempt_blob_name, original_filename in attempt_rows:
            blob_names.append(attempt_blob_name)
            if original_filename:
                download_names[attempt_blob_name] = original_filename
    except Exception as exc:
        return jsonify({"error": f"Unable to list files from blob storage: {exc}"}), 500

    return send_civil_blob_collection(
        container,
        blob_names,
        f"{case_key}.zip",
        "No files found for this DV PDF record",
        download_names=download_names,
    )


@app.route("/dv-pdf/file/<path:blob_name>")
def download_dv_pdf_file(blob_name):
    if "user_id" not in session:
        return redirect("/login")

    normalized = (blob_name or "").strip().strip("/")
    if not normalized or ".." in normalized:
        return jsonify({"error": "Invalid file path"}), 400

    try:
        blob_client = get_dv_pdf_blob_client(normalized)
        if not blob_client.exists():
            return jsonify({"error": "DV PDF file not found in blob storage"}), 404
        data = blob_client.download_blob().readall()
    except Exception as exc:
        return jsonify({"error": f"Unable to download DV PDF from blob storage: {exc}"}), 500

    filename = os.path.basename(normalized) or "dv_pdf.pdf"
    return send_file(
        io.BytesIO(data),
        mimetype="application/pdf",
        as_attachment=True,
        download_name=filename,
    )


@app.route("/dv-pdf/attempts/<int:attempt_id>/download")
def download_dv_service_attempt_pdf(attempt_id):
    if "user_id" not in session:
        return redirect("/login")
    conn = get_conn()
    try:
        ensure_dv_service_attempts_table(conn)
        cur = conn.cursor()
        cur.execute(
            "SELECT case_number, original_filename, blob_name FROM search.dv_service_attempts WHERE id = ?",
            attempt_id,
        )
        row = cur.fetchone()
    finally:
        conn.close()
    if not row or not row[2]:
        return jsonify({"error": "Service attempt PDF not found"}), 404
    try:
        blob = get_dv_pdf_blob_client(row[2])
        if not blob.exists():
            return jsonify({"error": "Service attempt PDF not found in blob storage"}), 404
        data = blob.download_blob().readall()
    except Exception as exc:
        return jsonify({"error": f"Unable to download service attempt PDF: {exc}"}), 500
    filename = secure_filename(row[1] or "") or f"Service Attempt {normalize_case_number_for_blob(row[0])}.pdf"
    return send_file(io.BytesIO(data), mimetype="application/pdf", as_attachment=True, download_name=filename)


@app.route("/downloads/dv-pdf.csv")
def download_dv_pdf_csv():
    if "user_id" not in session:
        return redirect("/login")
    try:
        if CONNECTION_STRING:
            container = ContainerClient.from_connection_string(CONNECTION_STRING, DV_PDF_BLOB_CONTAINER)
            blob = container.get_blob_client(DV_PDF_CSV_BLOB_NAME)
            if blob.exists():
                data = blob.download_blob().readall()
                return send_file(
                    io.BytesIO(data),
                    mimetype="text/csv",
                    as_attachment=True,
                    download_name="dv_pdf_records.csv",
                )
    except Exception:
        pass

    sync_dv_pdf_csv_to_local_and_blob()
    ensure_dv_pdf_storage()
    return send_file(
        DV_PDF_CSV_PATH,
        mimetype="text/csv",
        as_attachment=True,
        download_name="dv_pdf_records.csv",
    )


@app.route("/records", methods=["POST"])
def create_record():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    if not can_edit_records():
        return jsonify({"error": "You do not have permission to add records"}), 403

    payload = request.get_json(silent=True) or {}
    table_name = (payload.get("table") or "").strip()
    table_info = TABLE_DEFINITIONS.get(table_name)
    if not table_info:
        return jsonify({"error": "Invalid table selection"}), 400

    fields = payload.get("fields") or {}
    required_fields = REQUIRED_FIELDS_BY_TABLE.get(table_name, set())
    missing_fields = [field for field in required_fields if not str(fields.get(field, "")).strip()]
    if missing_fields:
        return jsonify({"error": f"Missing required fields: {', '.join(sorted(missing_fields))}"}), 400

    insert_data = {"department": table_info["department"], "source_file": "manual_entry"}

    for column in table_info["fields"]:
        if column not in ALL_EDITABLE_COLUMNS:
            continue
        value = fields.get(column)
        if value is None:
            continue
        clean_value = str(value).strip()
        if clean_value == "":
            continue
        if column in DATE_FIELDS:
            parsed = pd.to_datetime(clean_value, errors="coerce")
            clean_value = None if pd.isna(parsed) else parsed.strftime("%Y-%m-%d")
            if clean_value is None:
                continue
        elif column in DATETIME_FIELDS:
            parsed = pd.to_datetime(clean_value, errors="coerce")
            clean_value = None if pd.isna(parsed) else parsed.strftime("%Y-%m-%d %H:%M:%S")
            if clean_value is None:
                continue
        insert_data[column] = clean_value

    if "full_name" not in insert_data:
        first = insert_data.get("first_name", "")
        last = insert_data.get("last_name", "")
        combined = f"{first} {last}".strip()
        if combined:
            insert_data["full_name"] = combined

    if table_name == "BCSO Active Warrants":
        address_text = (insert_data.get("address") or "").strip()
        if address_text:
            x, y, confidence = geocode_address(address_text, include_confidence=True)
            insert_data["x"] = x
            insert_data["y"] = y
            insert_data["geocode_confidence"] = confidence
        else:
            insert_data["x"] = None
            insert_data["y"] = None
            insert_data["geocode_confidence"] = None

    conn = get_conn()
    try:
        cur = conn.cursor()
        if table_name == "BCSO Active Warrants":
            ensure_records_geocode_confidence_column(cur)
            conn.commit()
    finally:
        conn.close()

    columns = list(insert_data.keys())
    placeholders = ", ".join(["?"] * len(columns))
    sql = f"""
        INSERT INTO search.records ({", ".join(columns)})
        OUTPUT INSERTED.record_id
        VALUES ({placeholders})
    """

    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute(sql, tuple(insert_data[c] for c in columns))
        record_id = cur.fetchone()[0]
        if table_name == "BCSO Active Warrants":
            log_warrant_creation(cur, record_id, insert_data)
        write_activity(cur, "Add", f"{table_name} · record {record_id}")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return jsonify({"status": "success", "record_id": record_id})

@app.route("/civil-paper-attempts", methods=["POST"])
@app.route("/esri-webhook", methods=["POST"])
def esri_webhook():
    data = parse_request_json_lenient(request)
    attrs = data.get("feature", {}).get("attributes", {})

    def pick(*keys):
        for key in keys:
            if key in attrs:
                return attrs.get(key)
        return None

    record = {
        "Doc": pick("Doc", "doc"),
        "type": pick("type", "Type"),
        "Type of RFS": pick("Type of RFS", "r_type"),
        "Type of Child Support": pick("Type of Child Support", "type_of_child_support"),
        "doc address": pick("doc address", "doc_address"),
        "unit": pick("unit", "Unit"),
        "Resp Name": pick("Resp Name", "resp_name"),
        "AgId": pick("AgId", "Ag ID", "agol_id"),
        "Unit ID": pick("Unit ID", "unit_id"),
        "return Deputy": pick("return Deputy", "return_deputy"),
        "return Rank": pick("return Rank", "return_rank"),
        "return Sequence": pick("return Sequence", "return_sequence"),
        "return email": pick("return email", "return_email"),
        "Member Reporting": pick("Member Reporting", "member_reporting"),
        "Date and Time Attempted": parse_civil_papers_datetime(pick("Date and Time Attempted", "date_and_time_attempted")),
        "Service Disp": pick("Service Disp", "service_disp"),
        "Prior Attempt Date - Admin": parse_civil_papers_datetime(pick("Prior Attempt Date - Admin", "prior_attempt_date_admin")),
        "Prior Attempt Date": parse_civil_papers_datetime(pick("Prior Attempt Date", "prior_attempt_date")),
        "Location of Prior Attempt": pick("Location of Prior Attempt", "location_of_prior_attempt"),
        "method of service": pick("method of service", "method_of_service"),
        "Two prior": pick("Two prior", "two_prior"),
        "Name of Adult": pick("Name of Adult", "name_of_adult"),
        "Relationship to Respondent": pick("Relationship to Respondent", "relationship_to_respondent"),
        "Reason for Non Est": pick("Reason for Non Est", "reason_for_non_est"),
        "Notes from Attempt": pick("Notes from Attempt", "notes_from_attempt"),
        "Parent Document": pick("Parent Document", "parent_document"),
        "Date Received": parse_civil_papers_datetime(pick("Date Received", "date_received")),
        "globalid": pick("globalid", "global_id"),
        "objectid": pick("objectid", "object_id"),
    }

    conn = get_conn()
    try:
        cursor = conn.cursor()
        from ingest import insert_search_record_civil_papers
        insert_search_record_civil_papers(cursor, record)
        conn.commit()
    finally:
        conn.close()

    return jsonify({"status": "ok"})


@app.route("/civil-paper-serves", methods=["POST"])
@app.route("/esri-webhook1", methods=["POST"])
def esri_webhook1():
    data = request.get_json() or {}
    attributes = data.get("feature", {}).get("attributes", {})
    print("ATTRIBUTES:", attributes)

    def pick(*keys):
        for key in keys:
            if key in attributes:
                return attributes.get(key)
        return None

    def to_dt(ms):
        try:
            return datetime.utcfromtimestamp(int(ms) / 1000) if ms else None
        except Exception:
            return None

    def to_int(value):
        try:
            return int(value) if value not in (None, "") else None
        except Exception:
            return None

    def to_decimal(value):
        try:
            return float(value) if value not in (None, "") else None
        except Exception:
            return None

    record = {
        "intake_date": to_dt(pick("Intake Date", "intake_date")),
        "case_number": pick("Case Number", "case_number"),
        "re_issue": pick("Re-Issue", "re_issue"),
        "court_document_type": pick("Court Document Type", "court_document_type"),
        "type_of_child_support": pick("Child Support Type", "child_support_type"),
        "request_for_service_type": pick("Request for Service Type", "request_for_service_type"),
        "court_issued_date": to_dt(pick("Court Issued Date", "court_issued_date")),
        "trial_date": to_dt(pick("Trial Date", "trial_date")),
        "service_days": to_int(pick("Service Days", "service_days")),
        "expiration_date": to_dt(pick("Expiration Date", "expiration_date")),
        "check_or_money_order_number": pick("Check or Money Order Number", "check_or_money_order_number"),
        "payment_amount": to_decimal(pick("Payment Amount", "payment_amount")),
        "tenant_defendant_or_respondent": pick("Tenant, Defendant, or Respondent", "tenant_defendant_or_respondent"),
        "tenant_defendant_or_respondent_address": pick(
            "Tenant, Defendant or Respondent Address",
            "tenant_defendant_or_respondent_address",
        ),
        "apartment_unit_or_secondary_address": pick(
            "Apartment, Unit or Secondary Address",
            "apartment_unit_or_secondary_address",
        ),
        "area_number": pick("Area Number", "area_number"),
        "post_number": pick("Post Number", "post_number"),
        "petitioner_or_plaintiff_name": pick("Petitioner or Plaintiff Name", "petitioner_or_plaintiff_name"),
        "petitioner_address": pick("Petitioner Address", "petitioner_address"),
        "administrative_status": pick("Administrative Status", "administrative_status"),
        "service_method": pick("Service Method", "service_method"),
        "scheduled_date": to_dt(pick("Scheduled Date", "scheduled_date")),
        "unable_to_serve_reason": pick("Unable to Serve Reason", "unable_to_serve_reason"),
        "relationship": pick("Relationship", "relationship"),
        "age": pick("Age", "age"),
        "race": pick("Race", "race"),
        "sex": pick("Sex", "sex"),
        "height": pick("Height", "height"),
        "weight": pick("Weight", "weight"),
        "served_by": pick("Served By", "served_by"),
        "attempt_1": to_dt(pick("Attempt #1", "attempt_1")),
        "attempt_2": to_dt(pick("Attempt #2", "attempt_2")),
        "attempt_3": to_dt(pick("Attempt #3", "attempt_3")),
        "notes": pick("Notes", "Comments", "notes"),
        "parcel_pin": pick("Parcel PIN", "parcel_pin"),
        "serving_or_attempting_deputy": pick("Serving or Attempting Deputy", "serving_or_attempting_deputy"),
        "assigned_deputy": pick("Assigned Deputy", "assigned_deputy"),
        "due_date": to_dt(pick("Due Date", "due_date")),
        "date_time_served": to_dt(pick("Date and Time Served", "date_time_served")),
        "globalid": pick("globalid", "global_id"),
        "objectid": pick("objectid", "object_id"),
    }

    conn = get_conn()
    try:
        cursor = conn.cursor()
        from ingest import ensure_esri_webhook1_columns, insert_search_record_civil_papers_webhook1
        try:
            ensure_esri_webhook1_columns(cursor)
        except Exception as exc:
            print(f"WARNING: ensure_esri_webhook1_columns skipped: {exc}")
        insert_search_record_civil_papers_webhook1(cursor, record)
        conn.commit()
    finally:
        conn.close()

    return jsonify({"status": "ok"})

@app.route("/records/<int:record_id>", methods=["PATCH"])
def update_record(record_id):
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    if not can_edit_records():
        return jsonify({"error": "You do not have permission to edit records"}), 403

    payload = request.get_json(silent=True) or {}
    updates = payload.get("fields") or {}

    conn = get_conn()
    edits = []
    try:
        cur = conn.cursor()
        cur.execute("SELECT * FROM search.records WHERE record_id = ?", record_id)
        existing = cur.fetchone()
        if not existing:
            return jsonify({"error": "Record not found"}), 404

        existing_columns = [col[0] for col in cur.description]
        existing_record = dict(zip(existing_columns, existing))
        department_norm = normalize_department_name(existing_record.get("department"))
        is_bcso_active_warrants = department_norm == "bcso active warrants"
        is_wor_department = department_norm.startswith("warrant of restitution")
        if department_norm not in EDITABLE_DEPARTMENTS and not is_wor_department:
            return jsonify({"error": "Editing is not allowed for this department"}), 403

        set_parts = []
        values = []
        changed_fields = []

        for column, value in updates.items():
            if column == "issuing_judge" and not is_bcso_active_warrants:
                continue
            if column not in ALL_EDITABLE_COLUMNS:
                continue

            clean_value = ("" if value is None else str(value)).strip()
            if clean_value == "":
                db_value = None
            elif column in DATE_FIELDS:
                parsed = pd.to_datetime(clean_value, errors="coerce")
                db_value = None if pd.isna(parsed) else parsed.strftime("%Y-%m-%d")
            elif column in DATETIME_FIELDS:
                parsed = pd.to_datetime(clean_value, errors="coerce")
                db_value = None if pd.isna(parsed) else parsed.strftime("%Y-%m-%d %H:%M:%S")
            else:
                db_value = clean_value

            set_parts.append(f"{column} = ?")
            values.append(db_value)

            if is_bcso_active_warrants:
                old_value = existing_record.get(column)
                if normalize_edit_value(old_value) != normalize_edit_value(db_value):
                    changed_fields.append((column, old_value, db_value))

        if not set_parts:
            return jsonify({"error": "No valid fields provided"}), 400

        if is_bcso_active_warrants and "address" in updates and records_has_xy_columns(cur):
            ensure_records_geocode_confidence_column(cur)
            updated_address = ("" if updates.get("address") is None else str(updates.get("address"))).strip()
            if updated_address:
                x, y, confidence = geocode_address(updated_address, include_confidence=True)
            else:
                x, y, confidence = (None, None, None)
            upsert_set_value(set_parts, values, "x", x)
            upsert_set_value(set_parts, values, "y", y)
            upsert_set_value(set_parts, values, "geocode_confidence", confidence)

        values.append(record_id)

        cur.execute(
            f"UPDATE search.records SET {', '.join(set_parts)} WHERE record_id = ?",
            tuple(values)
        )

        if is_bcso_active_warrants and changed_fields:
            edited_by_email = get_current_user_email(cur)
            for column, old_value, new_value in changed_fields:
                field_label = BCSO_EDIT_FIELD_LABELS.get(column, column)
                change_summary = (
                    f"{edited_by_email} changed {field_label} "
                    f"from {describe_edit_value(old_value)} to {describe_edit_value(new_value)}"
                )
                cur.execute(
                    """
                    INSERT INTO search.record_edits (
                        record_id, edited_by_email, field_name, field_label,
                        old_value, new_value, change_summary
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record_id,
                        edited_by_email,
                        column,
                        field_label,
                        format_edit_value(old_value),
                        format_edit_value(new_value),
                        change_summary,
                    ),
                )

        if is_bcso_active_warrants:
            edits = fetch_record_edits(cur, record_id)

        conn.commit()
    finally:
        conn.close()

    return jsonify({"status": "success", "edits": edits})


@app.route("/records/<int:record_id>/edits")
def get_record_edits(record_id):
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401

    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT department FROM search.records WHERE record_id = ?", record_id)
        existing = cur.fetchone()
        if not existing:
            return jsonify({"error": "Record not found"}), 404

        if normalize_department_name(existing[0]) != "bcso active warrants":
            return jsonify({"error": "Edit history is only available for BCSO Active Warrants"}), 403

        edits = fetch_record_edits(cur, record_id)
    finally:
        conn.close()

    return jsonify({"edits": edits})


@app.route("/dv-pdf/records/<int:record_id>", methods=["PATCH"])
def update_dv_pdf_record(record_id):
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    if not can_edit_records():
        return jsonify({"error": "You do not have permission to edit records"}), 403

    payload = request.get_json(silent=True) or {}
    updates = payload.get("fields") or {}

    conn = get_conn()
    try:
        cur = conn.cursor()
        if not _dv_pdf_table_exists(cur):
            return jsonify({"error": "DV PDF table does not exist"}), 404
        _ensure_dv_pdf_optional_columns(cur)

        cur.execute("SELECT id FROM search.dv_pdf_records WHERE id = ?", record_id)
        existing = cur.fetchone()
        if not existing:
            return jsonify({"error": "Record not found"}), 404

        set_parts = []
        values = []

        if "case_number" in updates:
            set_parts.append("case_number = ?")
            values.append(str(updates.get("case_number") or "").strip())

        if "respondent_name" in updates:
            set_parts.append("respondent_name = ?")
            values.append(str(updates.get("respondent_name") or "").strip())

        if "issue_date" in updates:
            issue_text = str(updates.get("issue_date") or "").strip()
            parsed = pd.to_datetime(issue_text, errors="coerce")
            values.append(None if pd.isna(parsed) else parsed.strftime("%Y-%m-%d"))
            set_parts.append("issue_date = ?")

        if "order_type" in updates:
            set_parts.append("order_type = ?")
            values.append(str(updates.get("order_type") or "").strip())

        if "reverse_geocode_output" in updates and _dv_pdf_column_exists(cur, "csv_reverse_geocode_output"):
            set_parts.append("csv_reverse_geocode_output = ?")
            values.append(str(updates.get("reverse_geocode_output") or "").strip())

        if "order_disposition" in updates and _dv_pdf_column_exists(cur, "csv_order_disposition"):
            set_parts.append("csv_order_disposition = ?")
            values.append(str(updates.get("order_disposition") or "").strip())

        if not set_parts:
            return jsonify({"error": "No valid DV PDF fields provided"}), 400

        values.append(record_id)
        cur.execute(
            f"UPDATE search.dv_pdf_records SET {', '.join(set_parts)} WHERE id = ?",
            tuple(values),
        )
        conn.commit()
    finally:
        conn.close()

    return jsonify({"status": "success"})


@app.route("/records/<int:record_id>", methods=["DELETE"])
def delete_record(record_id):
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    if not can_delete_records():
        return jsonify({"error": "Only admins can delete records"}), 403

    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("SELECT department FROM search.records WHERE record_id = ?", record_id)
        existing = cur.fetchone()
        if not existing:
            return jsonify({"error": "Record not found"}), 404
        if normalize_department_name(existing[0]) not in EDITABLE_DEPARTMENTS:
            return jsonify({"error": "Deleting is not allowed for this department"}), 403

        cur.execute("DELETE FROM search.records WHERE record_id = ?", record_id)
        if cur.rowcount:
            write_activity(cur, "Delete", f"{existing[0]} · record {record_id}")
        conn.commit()
    finally:
        conn.close()

    return jsonify({"status": "success"})
@app.route("/run-ingest", methods=["GET"])
def run_ingest():
    force = (request.args.get("force") or "").strip().lower() in {"1", "true", "yes"}
    stale_after_minutes = int(os.getenv("INGEST_STALE_MINUTES", "30"))
    with INGEST_RUN_LOCK:
        current_status = INGEST_RUN_STATE.get("status")
        started_at_raw = INGEST_RUN_STATE.get("started_at")
        is_stale = False
        if current_status == "running" and started_at_raw:
            try:
                started_at_dt = datetime.fromisoformat(started_at_raw.replace("Z", "+00:00"))
                is_stale = (datetime.now(UTC) - started_at_dt).total_seconds() > (stale_after_minutes * 60)
            except Exception:
                is_stale = False

        if INGEST_RUN_STATE.get("status") == "running":
            if force or is_stale:
                INGEST_RUN_STATE.update({
                    "status": "idle",
                    "finished_at": datetime.now(UTC).isoformat(),
                    "error": f"Previous run reset (force={force}, stale={is_stale})",
                })
            else:
                return jsonify({
                    "status": "running",
                    "started_at": INGEST_RUN_STATE.get("started_at"),
                    "message": "Ingest pipeline is already running",
                }), 202

        if INGEST_RUN_STATE.get("status") == "running":
            return jsonify({
                "status": "running",
                "started_at": INGEST_RUN_STATE.get("started_at"),
                "message": "Ingest pipeline is already running",
            }), 202

        INGEST_RUN_STATE.update({
            "status": "running",
            "started_at": datetime.now(UTC).isoformat(),
            "finished_at": None,
            "steps": [],
            "error": None,
        })

    worker = threading.Thread(target=_run_ingest_pipeline_background, daemon=True)
    worker.start()

    return jsonify({
        "status": "started",
        "started_at": INGEST_RUN_STATE.get("started_at"),
    }), 202


@app.route("/run-ingest/status", methods=["GET"])
def run_ingest_status():
    with INGEST_RUN_LOCK:
        return jsonify(INGEST_RUN_STATE), 200


INGEST_RUN_LOCK = threading.Lock()
INGEST_RUN_STATE = {
    "status": "idle",
    "started_at": None,
    "finished_at": None,
    "steps": [],
    "error": None,
}


def _run_ingest_pipeline_background():
    try:
        from ingest import ingest_all_odyssey_civil_blobs

        steps = []
        ingest_all_odyssey_civil_blobs()
        steps.append({"step": "ingest_all_odyssey_civil_blobs", "status": "ok"})
        dv_result = ingest_dv_email_payloads_for_run()
        steps.append({"step": "ingest_dv_email_payloads_for_run", **dv_result})
        civil_return_result = ingest_civil_return_email_payloads_for_run()
        steps.append({"step": "ingest_civil_return_email_payloads_for_run", **civil_return_result})

        commands = [
            [sys.executable, "extract_doc_pop.py"],
            [sys.executable, "extract_jail_pop.py"],
            [sys.executable, "ingest_jail_csv.py"],
            [sys.executable, "ingest_doc_csv.py"],
        ]

        for cmd in commands:
            result = subprocess.run(cmd, capture_output=True, text=True)
            if result.returncode != 0:
                with INGEST_RUN_LOCK:
                    INGEST_RUN_STATE.update({
                        "status": "failed",
                        "finished_at": datetime.now(UTC).isoformat(),
                        "error": {
                            "failed_command": " ".join(cmd),
                            "stdout": result.stdout,
                            "stderr": result.stderr,
                        },
                        "steps": steps,
                    })
                return

            steps.append({
                "step": " ".join(cmd),
                "status": "ok",
                "stdout_tail": (result.stdout or "")[-500:],
            })

        with INGEST_RUN_LOCK:
            INGEST_RUN_STATE.update({
                "status": "completed",
                "finished_at": datetime.now(UTC).isoformat(),
                "steps": steps,
                "error": None,
            })
    except Exception as e:
        with INGEST_RUN_LOCK:
            INGEST_RUN_STATE.update({
                "status": "failed",
                "finished_at": datetime.now(UTC).isoformat(),
                "error": str(e),
            })
@app.route("/run-active-warrants", methods=["POST"])
def run_active_warrants():
    
    from ingest import ingest_bcso_active_warrants_csv
    ingest_bcso_active_warrants_csv()
    return "OK"

@app.route("/run-warrant-of-restitution", methods=["POST"])
def run_warrant_of_restitution():
    return {"OK"}


from ingest import ingest_wor
@app.route("/ingest-wor", methods=["POST"])
def ingest_wor_route():
    payload = request.get_json(silent=True) or {}
    result = ingest_wor(payload)
    return jsonify(result)


SEARCH_SECTION_KEYS = (
    "bcso_active_warrants",
    "warrants_to_audit",
    "civil_papers",
    "baltimore_jail_population",
    "doc_jail_population",
    "landlord_tenant",
    "warrant_of_restitution",
    "warrant_of_restitution_status",
    "dv_pdf",
    "returns",
    "daily_logs",
)

register_activity(app, get_conn, SEARCH_SECTION_KEYS)

SEARCH_SECTION_RECORD_DEPARTMENTS = {
    "bcso_active_warrants": ("BCSO_ACTIVE_WARRANTS",),
    "warrants_to_audit": ("Active Warrants",),
    "civil_papers": ("Civil Papers",),
    "baltimore_jail_population": ("Baltimore Jail Population",),
    "doc_jail_population": ("DOC Jail Population",),
    "landlord_tenant": ("Field Services Department",),
    "warrant_of_restitution": ("Warrant of Restitution",),
    "warrant_of_restitution_status": ("Warrant Of Restitution - Mdec",),
}

SEARCH_SECTION_RESPONSE_NAMES = {
    "bcso_active_warrants": "Bcso Active Warrants",
    "warrants_to_audit": "Active Warrants",
    "civil_papers": "Civil Papers",
    "baltimore_jail_population": "Baltimore Jail Population",
    "doc_jail_population": "Doc Jail Population",
    "landlord_tenant": "Field Services Department",
    "warrant_of_restitution": "Warrant Of Restitution",
    "warrant_of_restitution_status": "Warrant Of Restitution - Mdec",
}


def parse_search_filters(source):
    query = source.get("name", "").strip()
    case_number = source.get("case_number", "").strip()
    date_start = None
    date_end = None

    intake_date = source.get("intake_date", "").strip()
    if " to " in intake_date:
        parts = intake_date.split(" to ")
        if len(parts) == 2:
            date_start = parts[0].strip()
            date_end = parts[1].strip()

    last_x_days = source.get("last_x_days", "").strip()
    sex = source.get("sex", "").strip()
    race = source.get("race", "").strip()
    issuing_county = source.get("issuing_county", "").strip()
    sid = source.get("sid", "").strip()
    dob = source.get("dob", "").strip()
    court_document_type = source.get("court_document_type", "").strip()
    admin_status = source.get("admin_status", "").strip()
    address = source.get("address", "").strip()

    raw_search_sections = source.get("search_sections")
    if raw_search_sections is None or not str(raw_search_sections).strip():
        search_sections = set(SEARCH_SECTION_KEYS)
    elif str(raw_search_sections).strip() == "__none__":
        search_sections = set()
    else:
        search_sections = {
            item.strip()
            for item in str(raw_search_sections).split(",")
            if item.strip() in SEARCH_SECTION_KEYS
        }

    return {
        "query": query,
        "case_number": case_number or None,
        "date_start": date_start,
        "date_end": date_end,
        "last_x_days": last_x_days or None,
        "sex": sex or None,
        "race": race or None,
        "issuing_county": issuing_county or None,
        "sid": sid or None,
        "dob": dob or None,
        "court_document_type": court_document_type or None,
        "court_document_type_values": get_court_doc_type_values(court_document_type),
        "admin_status": admin_status or None,
        "admin_status_values": get_admin_status_values(admin_status),
        "address": address or None,
        "search_sections": search_sections,
    }


def json_safe_return(record):
    output = {}
    for key, value in (record or {}).items():
        output[key] = value.isoformat() if isinstance(value, (datetime, date)) else value
    return output


@app.route("/returns/<int:return_id>", methods=["GET"])
def get_return_details(return_id):
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    conn = get_conn()
    try:
        ensure_returns_tables(conn)
        record = get_return(conn, return_id)
        if not record:
            return jsonify({"error": "Return not found"}), 404
        activity = fetch_return_activity(conn, return_id)
    finally:
        conn.close()
    return jsonify({"record": json_safe_return(record), "activity": activity})


@app.route("/returns/<int:return_id>/status", methods=["PATCH"])
def patch_return_status(return_id):
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    payload = request.get_json(silent=True) or {}
    conn = get_conn()
    try:
        ensure_returns_tables(conn)
        cur = conn.cursor()
        actor_email = get_current_user_email(cur)
        try:
            if not claim_return_processing(
                conn,
                return_id,
                actor_email,
                takeover=bool(payload.get("takeover")),
            ):
                return jsonify({"error": "Return not found"}), 404
            updated = update_return_status(
                conn,
                return_id,
                payload.get("status"),
                actor_email,
                payload.get("reason_for_hold"),
            )
        except ReturnProcessingConflict as exc:
            return jsonify(exc.as_dict()), 409
        except ValueError as exc:
            conn.rollback()
            return jsonify({"error": str(exc)}), 400
        if not updated:
            return jsonify({"error": "Return not found"}), 404
        record = get_return(conn, return_id)
        activity = fetch_return_activity(conn, return_id)
    finally:
        conn.close()
    return jsonify({"status": "success", "record": json_safe_return(record), "activity": activity})


@app.route("/returns/<int:return_id>/download", methods=["GET"])
def download_return_pdf(return_id):
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    conn = get_conn()
    try:
        ensure_returns_tables(conn)
        cur = conn.cursor()
        actor_email = get_current_user_email(cur)
        try:
            claimed = claim_return_processing(
                conn,
                return_id,
                actor_email,
                takeover=request.args.get("takeover") == "1",
            )
        except ReturnProcessingConflict as exc:
            return jsonify(exc.as_dict()), 409
        if not claimed:
            return jsonify({"error": "Return not found"}), 404
        cur.execute(
            "SELECT blob_name, case_number FROM search.Returns WHERE mdec_return_id = ? AND is_active = 1",
            return_id,
        )
        row = cur.fetchone()
        if not row or not row[0]:
            return jsonify({"error": "Return PDF not found"}), 404
        blob_name = row[0]
        filename = safe_return_download_filename(row[1])
        log_return_activity(cur, return_id, "pdf_downloaded", "Return PDF downloaded.", actor_email)
        conn.commit()
    finally:
        conn.close()
    container = get_civil_files_container()
    return send_civil_blob_collection(
        container,
        [blob_name],
        filename,
        "Return PDF not found",
        single_download_name=filename,
    )


@app.route("/ingest-returns-email", methods=["GET", "POST"])
def ingest_returns_email_route():
    expected_key = (os.getenv("RETURNS_INGEST_KEY") or "").strip()
    supplied_key = (request.headers.get("X-Ingest-Key") or "").strip()
    if not expected_key:
        return jsonify({"error": "RETURNS_INGEST_KEY is not configured"}), 503
    if supplied_key != expected_key:
        return jsonify({"error": "Unauthorized"}), 401
    result = ingest_civil_return_email_payloads_for_run(source_folder="inbox", move_to_processed=True)
    status_code = 200 if result.get("status") in {"ok", "skipped"} else 500
    return jsonify(result), status_code


@app.route("/ingest-dv-service-attempts", methods=["GET", "POST"])
def ingest_dv_service_attempts_route():
    expected_key = (os.getenv("RETURNS_INGEST_KEY") or "").strip()
    supplied_key = (request.headers.get("X-Ingest-Key") or "").strip()
    if not expected_key:
        return jsonify({"error": "RETURNS_INGEST_KEY is not configured"}), 503
    if supplied_key != expected_key:
        return jsonify({"error": "Unauthorized"}), 401

    result = ingest_dv_service_attempt_emails_for_run()
    status_code = 200 if result.get("status") in {"ok", "skipped"} else 500
    return jsonify(result), status_code


@app.route("/sync-mdec-civil-documents", methods=["GET", "POST"])
def sync_mdec_civil_documents_route():
    expected_key = (os.getenv("RETURNS_INGEST_KEY") or "").strip()
    supplied_key = (request.headers.get("X-Ingest-Key") or "").strip()
    if not expected_key:
        return jsonify({"error": "RETURNS_INGEST_KEY is not configured"}), 503
    if supplied_key != expected_key:
        return jsonify({"error": "Unauthorized"}), 401

    conn = get_conn()
    try:
        ensure_civil_return_pdfs_table(conn)
        result = sync_mdec_civil_documents(conn, get_civil_files_container())
    except Exception as exc:
        app.logger.exception("MDEC Civil Papers sync failed")
        return jsonify({"status": "failed", "error": str(exc)}), 500
    finally:
        conn.close()
    status_code = 200 if result.get("status") in {"ok", "partial"} else 500
    return jsonify(result), status_code


def ensure_exports_table(conn):
    cur = conn.cursor()
    cur.execute("""
        IF OBJECT_ID('search.exports', 'U') IS NULL
        BEGIN
            CREATE TABLE search.exports (
                token NVARCHAR(100) NOT NULL PRIMARY KEY,
                url NVARCHAR(2000) NULL,
                status NVARCHAR(50) NOT NULL,
                error NVARCHAR(MAX) NULL,
                created_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
                updated_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
        END
    """)
    conn.commit()


def _sanitize_column_name(name, used):
    safe = re.sub(r"[^0-9a-zA-Z_]+", "_", str(name)).strip("_").lower()
    if not safe:
        safe = "raw"
    candidate = safe
    idx = 2
    while candidate in used:
        candidate = f"{safe}_{idx}"
        idx += 1
    used.add(candidate)
    return candidate


def _iter_export_rows(cursor, filters):
    select_sql = """
        r.record_id,
        r.full_name,
        r.sid,
        r.date_of_birth,
        r.facility,
        r.case_number,
        r.address,
        r.apt,
        r.x,
        r.y,
        r.city,
        r.state,
        r.postal_code,
        r.notes,
        r.court_document_type AS case_type,
        r.intake_date,
        COALESCE(r.issue_date, r.intake_date) AS record_date,
        r.warrant_status,
        r.disposition,
        r.warrant_id_number,
        r.issuing_judge,
        r.sex,
        r.race,
        r.issuing_county,
        r.department,
        r.source_file,
        r.created_at,
        rr.raw_payload
    """
    from_sql = """
        search.records r
        LEFT JOIN search.raw_records rr ON rr.record_id = r.record_id
    """
    sql, params = build_search_sql(
        select_sql=select_sql,
        from_sql=from_sql,
        name_query=filters["query"],
        case_number=filters["case_number"],
        dob=filters["dob"],
        sex=filters["sex"],
        race=filters["race"],
        date_start=filters["date_start"],
        date_end=filters["date_end"],
        issuing_county=filters["issuing_county"],
        last_x_days=filters["last_x_days"],
        sid=filters["sid"],
        court_doc_types=filters["court_document_type_values"],
        admin_status_values=filters["admin_status_values"],
        extra_where=["LOWER(LTRIM(RTRIM(r.department))) = 'field services department'"],
    )
    cursor.execute(sql, params)

    columns = [col[0] for col in cursor.description]
    while True:
        batch = cursor.fetchmany(500)
        if not batch:
            break
        for row in batch:
            mapped = dict(zip(columns, row))
            raw_payload = mapped.pop("raw_payload", None)
            flattened = {}
            if raw_payload:
                if isinstance(raw_payload, (bytes, bytearray)):
                    raw_payload = raw_payload.decode("utf-8", errors="ignore")
                if isinstance(raw_payload, str):
                    try:
                        raw_payload = json.loads(raw_payload)
                    except Exception:
                        raw_payload = {}
                if isinstance(raw_payload, dict):
                    for k, v in raw_payload.items():
                        flattened[f"raw_{k}"] = v
            yield mapped, flattened


def run_export_csv_job(token, filters):
    conn = get_conn()
    tmp_path = None
    try:
        ensure_exports_table(conn)
        cur = conn.cursor()
        cur.execute("UPDATE search.exports SET status = 'processing', updated_at = SYSUTCDATETIME() WHERE token = ?", token)
        conn.commit()

        base_headers = [
            "record_id", "full_name", "case_number",
            "address", "apt", "city", "state", "postal_code", "notes", "case_type", "intake_date",
            "record_date", "Event Type", "x", "y"
        ]

        headers = base_headers

        with tempfile.NamedTemporaryFile(mode="w", newline="", encoding="utf-8", suffix=".csv", delete=False) as tmp:
            tmp_path = tmp.name
            writer = csv.DictWriter(tmp, fieldnames=headers, extrasaction="ignore")
            writer.writeheader()

            write_cur = conn.cursor()
            for base_row, _ in _iter_export_rows(write_cur, filters):
                out = dict(base_row)
                out["Event Type"] = out.pop("disposition", "")
                writer.writerow(out)

        container = ContainerClient.from_connection_string(CONNECTION_STRING, EXPORT_CONTAINER_NAME)
        blob_name = f"{EXPORTS_BLOB_PREFIX}/landlord_tenant_export_{token}.csv"
        blob_client = container.get_blob_client(blob_name)
        with open(tmp_path, "rb") as data:
            blob_client.upload_blob(data, overwrite=True)

        blob_url = f"/export-download?token={token}"
        cur.execute(
            "UPDATE search.exports SET status = 'ready', url = ?, updated_at = SYSUTCDATETIME() WHERE token = ?",
            blob_url, token
        )
        conn.commit()
    except Exception as exc:
        cur = conn.cursor()
        cur.execute(
            "UPDATE search.exports SET status = 'failed', error = ?, updated_at = SYSUTCDATETIME() WHERE token = ?",
            str(exc), token
        )
        conn.commit()
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.remove(tmp_path)
        conn.close()


@app.route("/export-csv", methods=["POST"])
def export_csv():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401

    payload = request.get_json(silent=True) or {}
    filters = parse_search_filters(payload)

    conn = get_conn()
    try:
        ensure_exports_table(conn)
        token = uuid.uuid4().hex
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO search.exports (token, status) VALUES (?, 'started')",
            token
        )
        conn.commit()
    finally:
        conn.close()

    thread = threading.Thread(target=run_export_csv_job, args=(token, filters), daemon=True)
    thread.start()

    return jsonify({"status": "started", "token": token})


@app.route("/export-status")
def export_status():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401

    token = request.args.get("token", "").strip()
    if not token:
        return jsonify({"error": "token is required"}), 400

    conn = get_conn()
    try:
        ensure_exports_table(conn)
        cur = conn.cursor()
        cur.execute("SELECT status, url, error FROM search.exports WHERE token = ?", token)
        row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        return jsonify({"error": "token not found"}), 404

    status, url, error = row
    if status == "ready":
        return jsonify({"status": "ready", "url": url})
    if status == "failed":
        return jsonify({"status": "failed", "error": error})
    return jsonify({"status": "processing"})


@app.route("/export-download")
def export_download():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401

    token = request.args.get("token", "").strip()
    if not token:
        return jsonify({"error": "token is required"}), 400

    conn = get_conn()
    try:
        ensure_exports_table(conn)
        cur = conn.cursor()
        cur.execute("SELECT status FROM search.exports WHERE token = ?", token)
        row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        return jsonify({"error": "token not found"}), 404
    if row[0] != "ready":
        return jsonify({"error": "export not ready"}), 409

    container = ContainerClient.from_connection_string(CONNECTION_STRING, EXPORT_CONTAINER_NAME)
    blob_name = f"{EXPORTS_BLOB_PREFIX}/landlord_tenant_export_{token}.csv"
    blob_client = container.get_blob_client(blob_name)
    if not blob_client.exists():
        return jsonify({"error": "export file not found"}), 404

    data = blob_client.download_blob().readall()
    return send_file(
        io.BytesIO(data),
        mimetype="text/csv",
        as_attachment=True,
        download_name=f"landlord_tenant_export_{token}.csv",
    )


# ============================================================
# SEARCH ENDPOINT
# ============================================================



# Only search reads use this pool. Returning a connection rolls back pending work.
_search_checkout = threading.local()


class _NoWarmConnection(Exception):
    pass


def _connect_search_db():
    # An idle-count check alone races other requests and stale reconnections.
    # Only the optional side task is prohibited from opening a new session.
    if getattr(_search_checkout, "reuse_only", False):
        raise _NoWarmConnection()
    return get_conn()


# Keep healthy sessions regardless of age. Checkout validation below replaces
# stale sessions, and pool size still limits each process to two idle sessions.
_search_pool = QueuePool(_connect_search_db, pool_size=2, max_overflow=4, use_lifo=True)


@event.listens_for(_search_pool, "connect")
def _track_search_process(conn, record):
    record.info["pid"] = os.getpid()


@event.listens_for(_search_pool, "checkout")
def _validate_search_connection(conn, record, proxy):
    if record.info["pid"] != os.getpid():
        record.dbapi_connection = proxy.dbapi_connection = None
        raise pool_errors.DisconnectionError("Worker changed")
    if not record.info.get("used"):
        record.info["used"] = True
        record.info["reused"] = False
        return
    record.info["reused"] = True
    try:
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT 1")
            cursor.fetchone()
        finally:
            cursor.close()
    except Exception as exc:
        raise pool_errors.DisconnectionError("Stale search connection") from exc


# At most one extra SQL operation per worker. Never queue behind another
# request's background work or share a checked-out connection across threads.
_search_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="search")
_search_slot = threading.BoundedSemaphore(1)


def _try_background(fn, *args):
    if not _search_slot.acquire(blocking=False):
        return None
    try:
        future = _search_executor.submit(fn, *args)
    except RuntimeError:
        _search_slot.release()
        return None
    future.add_done_callback(lambda _: _search_slot.release())
    return future


def _warm_search_pool(*, recheck=False):
    # Called by the worker hook and authenticated page routes (fallback for
    # hosts that use their own Gunicorn configuration).
    if (recheck or _search_pool.checkedin() < 2) and not _search_pool.checkedout():
        _try_background(_open_search_connections)


app.extensions["warm_search_pool"] = _warm_search_pool


def _open_search_connections():
    held = []
    try:
        # Hold both checkouts so a LIFO pool cannot return the first one twice.
        for _ in range(2):
            if _search_pool.checkedout() > len(held):
                break
            held.append(_search_pool.connect())
    except Exception:
        app.logger.warning("Search prewarm failed, will connect on demand")
    finally:
        for conn in held:
            conn.close()


def _side_search(filters, include_logs, include_dv):
    # No Flask request or session access in this thread.
    stages = []
    last = time.perf_counter()

    def stamp(name):
        nonlocal last
        now = time.perf_counter()
        stages.append(f"{name};dur={(now - last) * 1000:.2f}")
        last = now

    if not _search_pool.checkedin():
        raise _NoWarmConnection()
    _search_checkout.reuse_only = True
    try:
        conn = _search_pool.connect()
    finally:
        del _search_checkout.reuse_only
    try:
        stamp("side_connect")
        logs = search_daily_logs(conn, filters) if include_logs else []
        stamp("daily_logs")
        dv = read_dv_pdf_records(filters, conn, stamp, defer_attempts=True) if include_dv else []
        stamp("dv_attempts_or_csv")
        return logs, dv, stages
    finally:
        conn.close()


def _search_response(data):
    # Keep Flask's date and decimal representations and its sorted key order.
    try:
        body = orjson.dumps(
            data, default=app.json.default,
            option=orjson.OPT_PASSTHROUGH_DATETIME | orjson.OPT_SORT_KEYS | orjson.OPT_APPEND_NEWLINE,
        )
    except orjson.JSONEncodeError:
        return jsonify(data)
    return app.response_class(body, mimetype="application/json")


def _history_signer():
    return URLSafeTimedSerializer(app.secret_key, salt="search-history-v1")


@app.post("/search-history")
def search_history():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    payload = request.get_json(silent=True)
    token = payload.get("token") if isinstance(payload, dict) else None
    if not isinstance(token, str):
        return jsonify({"error": "Missing history token"}), 400
    try:
        owner, section, ids = _history_signer().loads(token, max_age=3600)
    except BadData:
        return jsonify({"error": "Refresh search results"}), 403
    if owner != str(session["user_id"]) or section not in ("civil", "dv"):
        return jsonify({"error": "Unauthorized"}), 403

    conn = _search_pool.connect()
    try:
        if section == "civil":
            history = fetch_civil_return_pdf_history_for_records(ids, conn)
        else:
            history = fetch_dv_service_attempts_for_records(ids, conn, strict=True)
    finally:
        conn.close()
    result = jsonify(history)
    result.cache_control.no_store = True
    return result


@app.route("/search_all")
def search_all():
    if "user_id" not in session:
        return jsonify({"error": "Unauthorized"}), 401
    started = checkpoint = time.perf_counter()
    timings = []

    def mark(stage):
        # Only fixed stage names and elapsed milliseconds go into the header.
        nonlocal checkpoint
        now = time.perf_counter()
        timings.append(f"{stage};dur={(now - checkpoint) * 1000:.2f}")
        checkpoint = now

    global _apt_backfill_attempted
    filters = parse_search_filters(request.args)
    returns_queue = str(request.args.get("returns_queue") or "").strip().lower() in {"1", "true", "yes"}
    include_uploaded_returns = str(request.args.get("include_uploaded") or "").strip().lower() in {"1", "true", "yes"}
    selected_sections = filters["search_sections"]
    selected_record_sections = [
        key for key in SEARCH_SECTION_RECORD_DEPARTMENTS if key in selected_sections
    ]
    selected_departments = [
        department
        for key in selected_record_sections
        for department in SEARCH_SECTION_RECORD_DEPARTMENTS[key]
    ]

    mark("filters")
    defer_history = request.args.get("defer_history") == "1" and not returns_queue
    conn = _search_pool.connect()
    mark("connect")
    timings.append("pool_reused" if conn.info.get("reused") else "pool_new")
    side = None
    stale_spare = False
    try:
        if not returns_queue and ENABLE_APT_BACKFILL_ON_SEARCH and not _apt_backfill_attempted:
            try:
                backfill_landlord_tenant_apt(conn)
                conn.commit()
            except Exception as exc:
                print(f"WARN apt backfill skipped due to error: {exc}")
            finally:
                _apt_backfill_attempted = True
        include_logs = not returns_queue and "daily_logs" in selected_sections and not filters["admin_status"]
        include_dv = "dv_pdf" in selected_sections
        parallel_candidate = defer_history and selected_departments and (include_logs or include_dv)
        if parallel_candidate:
            if _search_pool.checkedin():
                side = _try_background(_side_search, filters.copy(), include_logs, include_dv)
                if side is None:
                    timings.append("side_busy")
            else:
                timings.append("side_no_spare")
        mark("backfill")
        records = [] if returns_queue or not selected_departments else search_by_name(
            conn,
            filters["query"],
            date_start=filters["date_start"],
            date_end=filters["date_end"],
            case_number=filters["case_number"],
            sid=filters["sid"],
            dob=filters["dob"],
            sex=filters["sex"],
            race=filters["race"],
            issuing_county=filters["issuing_county"],
            last_x_days=filters["last_x_days"],
            court_doc_types=filters["court_document_type_values"],
            admin_status_values=filters["admin_status_values"],
            departments=selected_departments,
            address_query=filters["address"],
            limit=None,
            timing=mark,
        )
        mark("records_map")
        if side is None:
            daily_logs = search_daily_logs(conn, filters) if include_logs else []
            mark("daily_logs")
        return_records = (
            search_returns(
                conn,
                filters,
                exclude_uploaded=returns_queue and not include_uploaded_returns,
                timing=mark,
            )
            if returns_queue or "returns" in selected_sections
            else []
        )
        mark("returns")
        if side is not None:
            try:
                daily_logs, dv_records, stages = side.result()
            except _NoWarmConnection:
                # An invalidated pool entry can still count as checked in.
                stale_spare = True
                side = None
                timings.append("side_no_spare")
            except Exception:
                # The optional second connection may be unavailable. Retry the
                # reads on the main connection, propagating any persistent error.
                app.logger.warning("Retrying search sections on primary connection")
                side = None
                timings.append("side_retry")
            else:
                mark("side_wait")
                timings.extend(stages)  # Overlap records and Returns timings.
            if side is None:
                daily_logs = search_daily_logs(conn, filters) if include_logs else []
                mark("daily_logs")
        address_details = (
            build_address_details(conn, [
                ("Records", records),
                ("Daily Logs", daily_logs),
                ("Returns", return_records),
            ])
            if filters["address"] else None
        )
        mark("address")
        # End the main read before helpers that may commit their own setup.
        conn.rollback()
        if not defer_history:
            records = enrich_civil_return_pdf_history(records, conn)
        mark("civil_history")
        if side is None and include_dv:
            dv_records = read_dv_pdf_records(filters, conn, mark, defer_attempts=defer_history)
            mark("dv_attempts_or_csv")
    finally:
        conn.close()
    mark("close")
    if parallel_candidate and side is None:
        _warm_search_pool(recheck=stale_spare)

    grouped = {}
    for r in records:
        dept = r["department"].title()
        grouped.setdefault(dept, []).append(r)

    default_departments = [
        SEARCH_SECTION_RESPONSE_NAMES[key] for key in selected_record_sections
    ]

    response = {}
    for dept, rows in grouped.items():
        response[dept] = {
            "count": len(rows),
            "records": rows,
        }

    for dept in default_departments:
        response.setdefault(dept, {"count": 0, "records": []})

    mark("group")
    if "dv_pdf" in selected_sections:
        response["DV PDF"] = {
            "count": len(dv_records),
            "records": dv_records,
        }
    if "daily_logs" in selected_sections:
        response["Daily Logs"] = {
            "count": len(daily_logs),
            "records": daily_logs,
        }
    if returns_queue or "returns" in selected_sections:
        response["Returns"] = {
            "count": len(return_records),
            "records": return_records,
        }
    if address_details is not None:
        response = {"Address Details": address_details, **response}

    if defer_history:
        for department, section in (("Civil Papers", "civil"), ("DV PDF", "dv")):
            info = response.get(department)
            if not info:
                continue
            ids = list(dict.fromkeys(row["record_id"] for row in info["records"] if row.get("record_id")))
            if ids:
                info["history_token"] = _history_signer().dumps((str(session["user_id"]), section, ids))

    mark("assemble")
    result = _search_response(response)
    mark("json")
    result.vary.add("Accept-Encoding")
    if (result.content_length or 0) >= 32768 and request.accept_encodings.best_match(
        ["gzip", "identity"]
    ) == "gzip":
        compressed = gzip.compress(result.get_data(), compresslevel=1, mtime=0)
        if len(compressed) < result.content_length:
            result.set_data(compressed)
            result.headers["Content-Encoding"] = "gzip"
        mark("gzip")
    timings.append(f"total;dur={(checkpoint - started) * 1000:.2f}")
    result.headers["Server-Timing"] = ", ".join(timings)
    return result

if __name__ == "__main__":
    app.run(debug=True)
