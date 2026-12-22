"""Regression checks for the search result fields used by civil grouping and editing."""
import unittest
from unittest.mock import Mock

from search_sql import search_by_name


class SearchDatesTest(unittest.TestCase):
    def test_public_timestamp_fields(self):
        conn = Mock()
        cursor = conn.cursor.return_value
        cursor.fetchone.return_value = (8, 512)
        cursor.description = [("date_time_attempted_iso",), ("date_time_served_iso",)]
        cursor.fetchall.return_value = [
            (None, None),
            ("2024-02-29T00:05", "2024-02-29T12:00"),
            ("2026-12-22T09:45", "2026-12-22T23:59"),
        ]
        empty, noon, evening = search_by_name(conn, "", limit=None)
        for field in ("date_time_attempted", "date_time_served"):
            for suffix in ("", "_iso", "_display"):
                self.assertIsNone(empty[field + suffix])
        self.assertEqual(noon["date_time_attempted"], "2024-02-29")
        self.assertEqual(noon["date_time_attempted_display"], "02-29-2024 12:05 AM")
        self.assertEqual(noon["date_time_served_display"], "02-29-2024 12:00 PM")
        self.assertEqual(evening["date_time_attempted_display"], "12-22-2026 09:45 AM")
        self.assertEqual(evening["date_time_served_iso"], "2026-12-22T23:59")
        self.assertEqual(evening["date_time_served_display"], "12-22-2026 11:59 PM")
