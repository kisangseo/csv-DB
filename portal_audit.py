"""Activity history for authenticated Search Portal requests."""
from datetime import UTC
from hashlib import sha256
from zoneinfo import ZoneInfo

from flask import abort, redirect, render_template, request, session
from sqlalchemy.pool import QueuePool

DOWNLOADS = {
    "download_latest_landlord_tenant_with_apt": "Latest landlord/tenant CSV",
    "download_wor_file": "Warrant of restitution file",
    "download_civil_return_pdf": "Civil return PDF",
    "download_civil_papers_files": "Civil papers files",
    "download_dv_case_files": "DV case files",
    "download_dv_pdf_file": "DV PDF",
    "download_dv_service_attempt_pdf": "DV service attempt PDF",
    "download_dv_pdf_csv": "DV CSV",
    "download_return_pdf": "Return PDF",
    "export_download": "Landlord/tenant CSV export",
}


def login_digest():
    # Only the digest goes into SQL. Bind admin access to an actual login.
    return sha256(session["logout_token"].encode()).hexdigest()


def write_activity(cursor, action, detail, digest=None):
    cursor.execute("""
        INSERT INTO search.portal_activity
            (actor_id, actor_email, action_name, detail, login_digest)
        SELECT CONVERT(nvarchar(128), user_id), email, ?, ?, ?
        FROM search.users WHERE user_id = ?
    """, action, detail[:512], digest, session["user_id"])


def register_activity(app, connect, sections):
    pool = QueuePool(connect, pool_size=2, max_overflow=2, timeout=2, recycle=300)

    def record(action, detail, digest=None):
        conn = pool.connect()
        try:
            write_activity(conn.cursor(), action, detail, digest)
            conn.commit()
        finally:
            conn.close()

    @app.before_request
    def require_download_identity():
        if request.endpoint in DOWNLOADS and "user_id" not in session:
            return redirect("/login")

    @app.after_request
    def audit_response(response):
        if "user_id" not in session:
            return response
        endpoint = request.endpoint
        try:
            if endpoint == "login" and request.method == "POST" and response.status_code == 302:
                record("Login", "Search Portal", login_digest())
            elif request.method == "GET" and response.status_code in (200, 206):
                if endpoint in DOWNLOADS:
                    detail = DOWNLOADS[endpoint]
                    for key in ("record_id", "return_pdf_id", "return_id", "attempt_id"):
                        value = str((request.view_args or {}).get(key) or request.args.get(key, ""))
                        if value.isdecimal() and len(value) <= 20:
                            detail += " · " + key.replace("_", " ") + " " + value
                    record("Download", detail)
                elif endpoint == "search_all":
                    if request.args.get("returns_queue", "").strip().lower() in {"1", "yes", "true"}:
                        record("Queue load", "Returns")
                    else:
                        selected = request.args.get("search_sections", "").strip()
                        keys = {s.strip() for s in selected.split(",")}
                        labels = [s.replace("_", " ") for s in sections if s in keys]
                        scope = "All sections" if not selected or len(labels) == len(sections) else ", ".join(labels)
                        record("Search", scope or "No sections")
        except Exception:
            # A telemetry failure must not turn a completed request into a 500.
            app.logger.error("Portal activity write failed for %s", endpoint)
        return response

    @app.post("/warrants/export-request")
    def warrant_export_request():
        if "user_id" not in session:
            abort(401)
        if not session.get("logout_token") or request.headers.get("X-Portal-Token") != session["logout_token"]:
            abort(403)
        record("Download", "BCSO Active Warrants CSV · browser export requested")
        return "", 204

    @app.get("/admin/activity")
    def portal_activity():
        if "user_id" not in session:
            return redirect("/login")
        if session.get("permission") != "admin" or not session.get("logout_token"):
            abort(403)
        before = request.args.get("before", type=int)
        if before is not None and not 0 < before < 2**63:
            abort(400)
        conn = pool.connect()
        try:
            cur = conn.cursor()
            # Recheck the current account on every page, including older pages.
            cur.execute("""
                SELECT u.permission FROM search.users u
                JOIN search.portal_activity a ON a.actor_id = CONVERT(nvarchar(128), u.user_id)
                WHERE u.user_id = ? AND u.is_active = 1
                  AND a.action_name = 'Login' AND a.login_digest = ?
            """, session["user_id"], login_digest())
            account = cur.fetchone()
            if not account or (account[0] or "").strip().lower() != "admin":
                abort(403, description="An active admin login is required. Sign in again if needed.")
            sql = """
                SELECT TOP (101) event_id, occurred_at, actor_email, action_name, detail
                FROM search.portal_activity
                WHERE NOT (action_name = 'Queue load' AND detail = 'Returns')
            """
            if before is not None:
                cur.execute(sql + " AND event_id < ? ORDER BY event_id DESC", before)
            else:
                cur.execute(sql + " ORDER BY event_id DESC")
            rows = cur.fetchall()
        finally:
            conn.close()
        eastern = ZoneInfo("America/New_York")
        events = [
            (stamp.replace(tzinfo=UTC).astimezone(eastern).strftime("%m/%d/%Y %I:%M:%S %p %Z"),
             email, action, detail)
            for _, stamp, email, action, detail in rows[:100]
        ]
        response = app.make_response(render_template(
            "portal_activity.html", events=events, logout_token=session["logout_token"],
            older=rows[99][0] if len(rows) > 100 else None, paged=before is not None,
        ))
        response.cache_control.no_store = True
        response.headers["X-Frame-Options"] = "DENY"
        return response
