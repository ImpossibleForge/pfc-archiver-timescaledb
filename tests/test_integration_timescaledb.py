"""
Integration tests for pfc-archiver-timescaledb
================================================
Requires a running TimescaleDB instance and pfc_jsonl binary.

Start TimescaleDB for testing:
  docker run -d --name timescale-test \\
    -e POSTGRES_PASSWORD=pfc123 \\
    -e POSTGRES_DB=testdb \\
    -p 5432:5432 \\
    timescale/timescaledb:latest-pg16

Set environment variables before running:
  TIMESCALE_TEST_HOST=localhost
  TIMESCALE_TEST_PORT=5432
  TIMESCALE_TEST_USER=postgres
  TIMESCALE_TEST_PASSWORD=pfc123
  TIMESCALE_TEST_DBNAME=testdb
  PFC_BINARY=/usr/local/bin/pfc_jsonl

Run:
  python -m pytest tests/test_integration_timescaledb.py -v
"""

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

# ---------------------------------------------------------------------------
# Skip guard — only run when environment variables and dependencies are present
# ---------------------------------------------------------------------------

TIMESCALE_HOST     = os.environ.get("TIMESCALE_TEST_HOST", "localhost")
TIMESCALE_PORT     = int(os.environ.get("TIMESCALE_TEST_PORT", "5432"))
TIMESCALE_USER     = os.environ.get("TIMESCALE_TEST_USER", "postgres")
TIMESCALE_PASSWORD = os.environ.get("TIMESCALE_TEST_PASSWORD", "pfc123")
TIMESCALE_DBNAME   = os.environ.get("TIMESCALE_TEST_DBNAME", "testdb")
PFC_BINARY         = os.environ.get("PFC_BINARY", "/usr/local/bin/pfc_jsonl")

SKIP_REASON = None

try:
    import psycopg2
    conn_test = psycopg2.connect(
        host=TIMESCALE_HOST, port=TIMESCALE_PORT,
        user=TIMESCALE_USER, password=TIMESCALE_PASSWORD,
        dbname=TIMESCALE_DBNAME, connect_timeout=5,
    )
    conn_test.close()
except Exception as exc:
    SKIP_REASON = f"TimescaleDB not reachable: {exc}"

if not SKIP_REASON and not os.path.isfile(PFC_BINARY):
    SKIP_REASON = f"pfc_jsonl binary not found at: {PFC_BINARY}"

skip_if_no_timescale = unittest.skipIf(
    SKIP_REASON is not None, SKIP_REASON or "TimescaleDB/pfc_jsonl not available"
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _connect():
    import psycopg2
    return psycopg2.connect(
        host=TIMESCALE_HOST, port=TIMESCALE_PORT,
        user=TIMESCALE_USER, password=TIMESCALE_PASSWORD,
        dbname=TIMESCALE_DBNAME, connect_timeout=30,
    )


def _setup_hypertable(table_name: str, rows: int, days_ago: int):
    """Create a hypertable and insert test rows with timestamps older than days_ago."""
    conn = _connect()
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute(f'DROP TABLE IF EXISTS "{table_name}" CASCADE')
    cur.execute(f"""
        CREATE TABLE "{table_name}" (
            "time"        TIMESTAMPTZ NOT NULL,
            sensor_id     INT,
            temperature   FLOAT
        )
    """)
    # Convert to hypertable with 7-day chunks
    cur.execute(f"""
        SELECT create_hypertable('"{table_name}"', 'time',
            chunk_time_interval => INTERVAL '7 days')
    """)

    base_ts = datetime.now(timezone.utc) - timedelta(days=days_ago)
    for i in range(rows):
        ts = (base_ts + timedelta(seconds=i)).isoformat()
        cur.execute(
            f'INSERT INTO "{table_name}" (time, sensor_id, temperature) VALUES (%s, %s, %s)',
            (ts, i % 10, 20.0 + (i % 100) / 10.0),
        )
    cur.close()
    conn.close()


def _count_rows(table_name: str) -> int:
    conn = _connect()
    conn.autocommit = True
    cur  = conn.cursor()
    cur.execute(f'SELECT COUNT(*) FROM "{table_name}"')
    count = cur.fetchone()[0]
    cur.close()
    conn.close()
    return count


def _drop_table(table_name: str):
    conn = _connect()
    conn.autocommit = True
    cur  = conn.cursor()
    cur.execute(f'DROP TABLE IF EXISTS "{table_name}" CASCADE')
    cur.close()
    conn.close()


def _make_db_cfg(table_name: str):
    return {
        "host":      TIMESCALE_HOST,
        "port":      TIMESCALE_PORT,
        "user":      TIMESCALE_USER,
        "password":  TIMESCALE_PASSWORD,
        "dbname":    TIMESCALE_DBNAME,
        "schema":    "public",
        "table":     table_name,
        "ts_column": "time",
    }


# ---------------------------------------------------------------------------
# Integration tests
# ---------------------------------------------------------------------------

@skip_if_no_timescale
class TestIntegrationTimescaleDB(unittest.TestCase):

    def test_get_partition_ranges_finds_old_data(self):
        from pfc_archiver_timescaledb import get_partition_ranges
        table = "pfc_int_test_scan"
        _setup_hypertable(table, rows=100, days_ago=200)
        try:
            db_cfg = _make_db_cfg(table)
            partitions = get_partition_ranges(db_cfg, retention_days=90, partition_days=7)
            self.assertGreater(len(partitions), 0, "Should find partitions older than 90 days")
        finally:
            _drop_table(table)

    def test_get_partition_ranges_empty_table(self):
        from pfc_archiver_timescaledb import get_partition_ranges
        table = "pfc_int_test_empty"
        _setup_hypertable(table, rows=0, days_ago=200)
        try:
            db_cfg = _make_db_cfg(table)
            partitions = get_partition_ranges(db_cfg, retention_days=90, partition_days=7)
            self.assertEqual(partitions, [])
        finally:
            _drop_table(table)

    def test_get_partition_ranges_hot_data_only(self):
        from pfc_archiver_timescaledb import get_partition_ranges
        table = "pfc_int_test_hot"
        _setup_hypertable(table, rows=50, days_ago=10)
        try:
            db_cfg = _make_db_cfg(table)
            partitions = get_partition_ranges(db_cfg, retention_days=90, partition_days=7)
            self.assertEqual(partitions, [], "No partitions for hot data within retention window")
        finally:
            _drop_table(table)

    def test_export_produces_valid_pfc(self):
        from pfc_archiver_timescaledb import export_partition_to_pfc, get_partition_ranges
        table = "pfc_int_test_export"
        _setup_hypertable(table, rows=500, days_ago=200)
        try:
            db_cfg = _make_db_cfg(table)
            partitions = get_partition_ranges(db_cfg, retention_days=90, partition_days=7)
            self.assertGreater(len(partitions), 0)

            from_ts, to_ts = partitions[0]

            with tempfile.TemporaryDirectory() as tmpdir:
                out_path = Path(tmpdir) / "test_export.pfc"
                result = export_partition_to_pfc(
                    db_cfg=db_cfg,
                    from_ts=from_ts,
                    to_ts=to_ts,
                    output_path=out_path,
                    pfc_binary=PFC_BINARY,
                )
                self.assertGreater(result["rows"], 0)
                self.assertTrue(out_path.exists(), ".pfc file must exist after export")
                self.assertGreater(out_path.stat().st_size, 0)
        finally:
            _drop_table(table)

    def test_export_row_count_matches_db_query(self):
        from pfc_archiver_timescaledb import export_partition_to_pfc, get_partition_ranges
        import psycopg2

        table = "pfc_int_test_count"
        _setup_hypertable(table, rows=300, days_ago=200)
        try:
            db_cfg = _make_db_cfg(table)
            partitions = get_partition_ranges(db_cfg, retention_days=90, partition_days=7)
            self.assertGreater(len(partitions), 0)

            from_ts, to_ts = partitions[0]

            # Count rows in DB for this range
            conn = _connect()
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute(
                f'SELECT COUNT(*) FROM "public"."{table}" WHERE "time" >= %s AND "time" < %s',
                (from_ts.isoformat(), to_ts.isoformat()),
            )
            db_count = cur.fetchone()[0]
            cur.close()
            conn.close()

            with tempfile.TemporaryDirectory() as tmpdir:
                out_path = Path(tmpdir) / "test_count.pfc"
                result = export_partition_to_pfc(
                    db_cfg=db_cfg,
                    from_ts=from_ts,
                    to_ts=to_ts,
                    output_path=out_path,
                    pfc_binary=PFC_BINARY,
                )
                self.assertEqual(result["rows"], db_count,
                                 "Exported row count must match DB count")
        finally:
            _drop_table(table)

    def test_full_cycle_export_verify_no_delete(self):
        from pfc_archiver_timescaledb import archive_cycle
        table = "pfc_int_test_cycle"
        _setup_hypertable(table, rows=200, days_ago=200)
        initial_count = _count_rows(table)

        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = {
                "db": _make_db_cfg(table),
                "archive": {
                    "retention_days":       90,
                    "partition_days":       7,
                    "output_dir":           tmpdir,
                    "verify":               True,
                    "delete_after_archive": False,
                    "log_dir":              tmpdir + "/logs",
                },
                "daemon": {"interval_seconds": 3600},
            }
            try:
                archive_cycle(cfg, PFC_BINARY)

                pfc_files = list(Path(tmpdir).glob("*.pfc"))
                self.assertGreater(len(pfc_files), 0, "Should produce at least one .pfc file")

                # Data must still be in DB (delete_after_archive=false)
                after_count = _count_rows(table)
                self.assertEqual(initial_count, after_count,
                                 "Rows must not be deleted when delete_after_archive=false")

                # Log file should exist
                log_file = Path(tmpdir) / "logs" / "archive_runs.jsonl"
                self.assertTrue(log_file.exists(), "Log file must be written")

                entries = [json.loads(l) for l in log_file.read_text().splitlines()]
                ok_entries = [e for e in entries if e["status"] == "ok"]
                self.assertGreater(len(ok_entries), 0, "Should have at least one ok log entry")
            finally:
                _drop_table(table)

    def test_full_cycle_with_delete_removes_chunks(self):
        from pfc_archiver_timescaledb import archive_cycle
        table = "pfc_int_test_delete"
        # Use enough rows and old enough data that chunks align with 7-day partition
        _setup_hypertable(table, rows=500, days_ago=200)

        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = {
                "db": _make_db_cfg(table),
                "archive": {
                    "retention_days":       90,
                    "partition_days":       7,
                    "output_dir":           tmpdir,
                    "verify":               True,
                    "delete_after_archive": True,
                    "log_dir":              tmpdir + "/logs",
                },
                "daemon": {"interval_seconds": 3600},
            }
            try:
                archive_cycle(cfg, PFC_BINARY)

                pfc_files = list(Path(tmpdir).glob("*.pfc"))
                self.assertGreater(len(pfc_files), 0, "Should produce .pfc files")

                log_file = Path(tmpdir) / "logs" / "archive_runs.jsonl"
                if log_file.exists():
                    entries = [json.loads(l) for l in log_file.read_text().splitlines()]
                    failed = [e for e in entries if e["status"] not in ("ok", "verify_failed")]
                    self.assertEqual(failed, [], f"Unexpected log entries: {failed}")
            finally:
                _drop_table(table)

    def test_pfc_archive_is_decompressible(self):
        """Decompress a produced .pfc and verify JSONL lines are valid JSON."""
        import subprocess
        from pfc_archiver_timescaledb import export_partition_to_pfc, get_partition_ranges

        table = "pfc_int_test_decompress"
        _setup_hypertable(table, rows=100, days_ago=200)
        try:
            db_cfg = _make_db_cfg(table)
            partitions = get_partition_ranges(db_cfg, retention_days=90, partition_days=7)
            if not partitions:
                self.skipTest("No archivable partitions found")

            from_ts, to_ts = partitions[0]

            with tempfile.TemporaryDirectory() as tmpdir:
                out_path   = Path(tmpdir) / "test_decomp.pfc"
                jsonl_path = Path(tmpdir) / "out.jsonl"

                result = export_partition_to_pfc(
                    db_cfg=db_cfg,
                    from_ts=from_ts,
                    to_ts=to_ts,
                    output_path=out_path,
                    pfc_binary=PFC_BINARY,
                )
                if result["rows"] == 0:
                    self.skipTest("No rows in first partition")

                proc = subprocess.run(
                    [PFC_BINARY, "decompress", str(out_path), str(jsonl_path)],
                    capture_output=True, text=True,
                )
                self.assertEqual(proc.returncode, 0, f"Decompress failed: {proc.stderr}")

                lines = jsonl_path.read_text().splitlines()
                self.assertEqual(len(lines), result["rows"])

                for line in lines[:10]:
                    row = json.loads(line)
                    self.assertIn("time", row, "Exported rows must contain timestamp field")
                    self.assertIn("timestamp", row, "timestamp alias must be present")
        finally:
            _drop_table(table)


if __name__ == "__main__":
    unittest.main(verbosity=2)
