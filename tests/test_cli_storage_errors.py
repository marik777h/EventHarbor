import contextlib
import io
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from eventharbor.cli import main


class CliStorageErrorTests(unittest.TestCase):
    def invoke_error(self, args, expected_status):
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as stopped:
                main(args)
        self.assertEqual(stopped.exception.code, expected_status)
        self.assertEqual(stdout.getvalue(), "")
        self.assertEqual(len(stderr.getvalue().splitlines()), 1)
        self.assertNotIn("sensitive", stderr.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())
        return stderr.getvalue()

    def test_initialization_classifies_primary_and_extended_storage_errors(self):
        for code, expected in ((sqlite3.SQLITE_BUSY, 75), (sqlite3.SQLITE_LOCKED, 75),
                               (sqlite3.SQLITE_BUSY | (2 << 8), 75),
                               (sqlite3.SQLITE_LOCKED | (1 << 8), 75),
                               (sqlite3.SQLITE_CORRUPT, 1), (sqlite3.SQLITE_READONLY, 1),
                               (None, 1)):
            with self.subTest(code=code):
                error = sqlite3.OperationalError("sensitive database path and SQL")
                if code is not None:
                    error.sqlite_errorcode = code
                with patch("eventharbor.cli.Queue", side_effect=error) as constructor:
                    self.invoke_error(["stats"], expected)
                    constructor.assert_called_once()

    def test_mutation_failure_is_not_retried_or_reported_as_success(self):
        error = sqlite3.OperationalError("sensitive failure after possible commit")
        error.sqlite_errorcode = sqlite3.SQLITE_BUSY
        with patch("eventharbor.cli.Queue") as constructor:
            queue = constructor.return_value
            queue.enqueue.side_effect = error
            text = self.invoke_error(["enqueue", "demo", "{}", "--key", "request-1"], 75)
            self.assertIn("inspect state before retrying", text)
            self.assertEqual(queue.enqueue.call_count, 1)

    def test_real_corrupt_and_inaccessible_databases_have_clean_process_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            corrupt = root / "sensitive-corrupt.db"
            corrupt.write_bytes(b"not a SQLite database" * 100)
            for path in (corrupt, root / "sensitive-missing" / "jobs.db"):
                with self.subTest(path=path.name):
                    result = subprocess.run([sys.executable, "-m", "eventharbor", "--db",
                                             str(path), "stats"], capture_output=True,
                                            text=True, timeout=30)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertEqual(result.stdout, "")
                    self.assertEqual(result.stderr, "error: database operation failed; check database access and integrity\n")
            self.assertEqual(corrupt.read_bytes(), b"not a SQLite database" * 100)

    def test_domain_errors_keep_their_existing_exit_status(self):
        with patch("eventharbor.cli.Queue") as constructor:
            constructor.return_value.get.return_value = None
            self.assertIn("job not found", self.invoke_error(["show", "missing"], 2))
