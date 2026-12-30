import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

from flask import Flask, redirect, render_template, session

from portal_audit import register_activity, write_activity


class PortalAuditTest(unittest.TestCase):
    def setUp(self):
        self.db = MagicMock()
        self.cur = self.db.cursor.return_value
        self.app = Flask(__name__, template_folder=str(Path(__file__).resolve().parents[1] / "templates"))
        self.app.config.update(TESTING=True, SECRET_KEY="test-only")
        register_activity(self.app, lambda: self.db, ("returns", "civil_papers"))
        self.app.add_url_rule("/", "home", lambda: render_template(
            "portal_header.html", user_permission=session.get("permission"), logout_token="test"))
        self.app.add_url_rule("/logout", "logout", lambda: "")
        self.app.add_url_rule("/login", "login", lambda: redirect("/"), methods=["POST"])
        self.app.add_url_rule("/search_all", "search_all", lambda: "ok")
        self.app.add_url_rule("/file/<int:return_id>", "download_return_pdf",
                              lambda return_id: ("ok", 200 if return_id else 404))
        self.client = self.app.test_client()

    def sign_in(self, role="admin"):
        with self.client.session_transaction() as state:
            state.update(user_id=42, permission=role, logout_token="session-test")

    def test_direct_access(self):
        self.assertEqual(self.client.get("/admin/activity").location, "/login")
        for role in ("view", "edit", ""):
            self.sign_in(role)
            self.assertNotIn(b"Activity log", self.client.get("/").data)
            self.assertEqual(self.client.get("/admin/activity?before=500").status_code, 403)
        self.cur.execute.assert_not_called()

    def test_rechecks_admin_before_reading(self):
        self.sign_in()
        for account in (None, ("edit",), ("view",)):
            self.cur.fetchone.return_value = account
            self.assertEqual(self.client.get("/admin/activity").status_code, 403)
        self.cur.fetchall.assert_not_called()
        self.assertIn("is_active = 1", self.cur.execute.call_args.args[0])
        self.assertIn("login_digest", self.cur.execute.call_args.args[0])

    def test_admin_history(self):
        self.sign_in()
        self.assertIn(b"Activity log", self.client.get("/").data)
        self.cur.fetchone.return_value = ("admin",)
        self.cur.fetchall.return_value = [
            (n, datetime(2026, 12, 30, 17), "test@example.org", "Search", "<detail>")
            for n in range(101, 0, -1)]
        result = self.client.get("/admin/activity")
        self.assertEqual(result.status_code, 200)
        self.assertTrue(result.cache_control.no_store)
        self.assertEqual(result.data.count(b"&lt;detail&gt;"), 100)
        self.assertIn(b"before=2", result.data)

    def test_events(self):
        self.sign_in()
        self.client.post("/login")
        self.assertEqual(self.cur.execute.call_args.args[1], "Login")
        self.client.get("/search_all?name=private&search_sections=returns")
        self.assertEqual(self.cur.execute.call_args.args[1:3], ("Search", "returns"))
        self.client.get("/search_all?returns_queue=1")
        self.assertEqual(self.cur.execute.call_args.args[1], "Queue load")
        self.client.get("/file/10?token=private")
        self.assertEqual(self.cur.execute.call_args.args[1], "Download")
        self.assertNotIn("private", str(self.cur.execute.call_args_list))
        self.client.get("/file/0")
        self.assertEqual(self.db.commit.call_count, 4)
        with self.app.test_request_context():
            session["user_id"] = 42
            for action in ("Add", "Delete"):
                write_activity(self.cur, action, "record 10")
                self.assertEqual(self.cur.execute.call_args.args[1:], (action, "record 10", None, 42))

    def test_csv(self):
        self.sign_in("view")
        url = "/warrants/export-request"
        self.assertEqual(self.client.post(url).status_code, 403)
        self.assertEqual(self.client.post(url, headers={"X-Portal-Token": "session-test"}).status_code, 204)
        self.assertEqual(self.cur.execute.call_args.args[1], "Download")
