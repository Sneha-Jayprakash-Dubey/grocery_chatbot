"""
Pytest configuration — runs before any test file.

IMPORTANT: this points the app at a throwaway test database (instead of
your real orders.db) BEFORE app.py is imported anywhere, so running tests
never touches or corrupts your real order data.
"""
import os
import sys
import tempfile

# Point at a temporary DB file for the whole test session
_test_db_fd, _test_db_path = tempfile.mkstemp(suffix=".db")
os.environ["DATABASE_PATH"] = _test_db_path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))