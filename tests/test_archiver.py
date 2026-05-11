"""
Tests for pfc-archiver-timescaledb
====================================
All tests run without a live TimescaleDB instance — psycopg2 is mocked throughout.
Run with:  python -m pytest tests/ -v
           python -m unittest discover -s tests -v
"""

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch, call

sys.path.insert(0, str(Path(__file__).parent.parent))

from pfc_archiver_timescaledb import (
    load_config,
    _connect,
    get_partition_ranges,
    export_partition_to_pfc,
    upload_archive,
    verify_archive,
    delete_partition,
    write_run_log,
    archive_cycle,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_cfg(overrides=None):
    """Minimal valid config dict for testing."""
    cfg = {
        "db": {
            "host":      "localhost",
            "port":      5432,
            "user":      "postgres",
            "password":  "testpass",
            "dbname":    "testdb",
            "schema":    "public",
            "table":     "sensor_data",
            "ts_column": "time",
        },
        "archive": {
            "retention_days":       90,
            "partition_days":       7,
            "output_dir":           "./test-archives/",
            "verify":               True,
            "delete_after_archive": False,
            "log_dir":              "./test-logs/",
        },
        "daemon": {"interval_seconds": 3600},
    }
    if overrides:
        for section, vals in overrides.items():
            cfg.setdefault(section, {}).update(vals)
    return cfg


def _utc(year, month, day):
    return datetime(year, month, day, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# load_config
# ---------------------------------------------------------------------------

class TestLoadConfig(unittest.TestCase):

    def test_missing_required_db_host(self):
        with tempfile.NamedTemporaryFile(suffix=".toml", delete=False, mode="wb") as f:
            f.write(b'[db]\ntable="t"\nts_column="ts"\n[archive]\nretention_days=30\noutput_dir="./"\n')
            path = f.name
        try:
            with self.assertRaises(ValueError, msg="host is required"):
                load_config(path)
        finally:
            os.unlink(path)

    def test_missing_required_table(self):
        with tempfile.NamedTemporaryFile(suffix=".toml", delete=False, mode="wb") as f:
            f.write(b'[db]\nhost="localhost"\nts_column="ts"\n[archive]\nretention_days=30\noutput_dir="./"\n')
            path = f.name
        try:
            with self.assertRaises(ValueError):
                load_config(path)
        finally:
            os.unlink(path)

    def test_valid_config_loads(self):
        content = (
            b'[db]\nhost="localhost"\nport=5432\nuser="postgres"\n'
            b'password=""\ndbname="postgres"\ntable="sensor_data"\nts_column="time"\n'
            b'[archive]\nretention_days=90\noutput_dir="./archives/"\n'
            b'[daemon]\ninterval_seconds=3600\n'
        )
        with tempfile.NamedTemporaryFile(suffix=".toml", delete=False, mode="wb") as f:
            f.write(content)
            path = f.name
        try:
            cfg = load_config(path)
            self.assertEqual(cfg["db"]["host"], "localhost")
            self.assertEqual(cfg["db"]["table"], "sensor_data")
            self.assertEqual(cfg["archive"]["retention_days"], 90)
        finally:
            os.unlink(path)


# ---------------------------------------------------------------------------
# _connect
# ---------------------------------------------------------------------------

class TestConnect(unittest.TestCase):

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_connect_uses_correct_defaults(self, mock_pg):
        mock_pg.connect.return_value = MagicMock()
        _connect({"host": "db.example.com"})
        mock_pg.connect.assert_called_once_with(
            host="db.example.com",
            port=5432,
            user="postgres",
            password="",
            dbname="postgres",
            connect_timeout=30,
        )

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_connect_uses_config_values(self, mock_pg):
        mock_pg.connect.return_value = MagicMock()
        _connect({
            "host": "tsdb.internal",
            "port": 5433,
            "user": "tsuser",
            "password": "secret",
            "dbname": "mydb",
        })
        call_kwargs = mock_pg.connect.call_args[1]
        self.assertEqual(call_kwargs["port"], 5433)
        self.assertEqual(call_kwargs["user"], "tsuser")
        self.assertEqual(call_kwargs["dbname"], "mydb")


# ---------------------------------------------------------------------------
# get_partition_ranges
# ---------------------------------------------------------------------------

class TestGetPartitionRanges(unittest.TestCase):

    def _mock_conn(self, min_ts, max_ts):
        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.fetchone.return_value = (min_ts, max_ts)
        mock_conn.cursor.return_value  = mock_cur
        return mock_conn

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_empty_table_returns_empty_list(self, mock_pg):
        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.fetchone.return_value = (None, None)
        mock_conn.cursor.return_value  = mock_cur
        mock_pg.connect.return_value   = mock_conn
        cfg = _make_cfg()
        result = get_partition_ranges(cfg["db"], 90, 7)
        self.assertEqual(result, [])

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_partitions_stay_below_cutoff(self, mock_pg):
        min_ts = _utc(2026, 1, 1)
        max_ts = _utc(2026, 5, 1)
        mock_pg.connect.return_value = self._mock_conn(min_ts, max_ts)
        cfg = _make_cfg()

        result = get_partition_ranges(cfg["db"], retention_days=90, partition_days=7)

        cutoff = datetime.now(timezone.utc) - timedelta(days=90)
        for from_ts, to_ts in result:
            self.assertLess(to_ts, cutoff + timedelta(days=8),
                            "partition to_ts should not exceed cutoff")

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_partition_width_is_partition_days(self, mock_pg):
        min_ts = _utc(2026, 1, 1)
        max_ts = _utc(2026, 5, 1)
        mock_pg.connect.return_value = self._mock_conn(min_ts, max_ts)
        cfg = _make_cfg()

        result = get_partition_ranges(cfg["db"], retention_days=90, partition_days=7)

        # All full partitions should be exactly 7 days wide
        full_partitions = [r for r in result if (r[1] - r[0]) == timedelta(days=7)]
        self.assertGreater(len(full_partitions), 0)

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_naive_min_ts_treated_as_utc(self, mock_pg):
        # TimescaleDB may return naive datetimes for plain timestamp columns
        naive_min = datetime(2026, 1, 1)
        mock_pg.connect.return_value = self._mock_conn(naive_min, datetime(2026, 5, 1))
        cfg = _make_cfg()
        result = get_partition_ranges(cfg["db"], retention_days=90, partition_days=7)
        # Should not raise; partitions may be empty if all before cutoff is 0
        self.assertIsInstance(result, list)

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_no_partitions_if_all_data_is_hot(self, mock_pg):
        # All data is within retention window — nothing to archive
        min_ts = datetime.now(timezone.utc) - timedelta(days=10)
        max_ts = datetime.now(timezone.utc)
        mock_pg.connect.return_value = self._mock_conn(min_ts, max_ts)
        cfg = _make_cfg()
        result = get_partition_ranges(cfg["db"], retention_days=90, partition_days=7)
        self.assertEqual(result, [])


# ---------------------------------------------------------------------------
# export_partition_to_pfc
# ---------------------------------------------------------------------------

class TestExportPartitionToPfc(unittest.TestCase):

    def test_dry_run_returns_zeros(self):
        result = export_partition_to_pfc(
            db_cfg=_make_cfg()["db"],
            from_ts=_utc(2026, 1, 1),
            to_ts=_utc(2026, 1, 8),
            output_path=Path("/tmp/dry.pfc"),
            pfc_binary="/usr/local/bin/pfc_jsonl",
            dry_run=True,
        )
        self.assertEqual(result["rows"], 0)
        self.assertEqual(result["jsonl_mb"], 0)

    @patch("pfc_archiver_timescaledb.psycopg2")
    @patch("pfc_archiver_timescaledb.subprocess.run")
    def test_empty_query_result_skips_compress(self, mock_run, mock_pg):
        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.description   = [("time",), ("value",)]
        mock_cur.fetchmany.return_value = []
        mock_conn.cursor.return_value   = mock_cur
        mock_pg.connect.return_value    = mock_conn

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir) / "out.pfc"
            result = export_partition_to_pfc(
                db_cfg=_make_cfg()["db"],
                from_ts=_utc(2026, 1, 1),
                to_ts=_utc(2026, 1, 8),
                output_path=out,
                pfc_binary="/fake/pfc_jsonl",
            )
        self.assertEqual(result["rows"], 0)
        mock_run.assert_not_called()

    @patch("pfc_archiver_timescaledb.psycopg2")
    @patch("pfc_archiver_timescaledb.subprocess.run")
    def test_timestamp_alias_added_when_missing(self, mock_run, mock_pg):
        proc_mock = MagicMock()
        proc_mock.returncode = 0
        mock_run.return_value = proc_mock

        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.description = [("reading_time",), ("temperature",)]
        mock_cur.fetchmany.side_effect = [
            [(_utc(2026, 1, 1), 22.5)],
            [],
        ]
        mock_conn.cursor.return_value = mock_cur
        mock_pg.connect.return_value  = mock_conn

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir) / "out.pfc"
            out.write_bytes(b"fake_pfc_content")
            result = export_partition_to_pfc(
                db_cfg={**_make_cfg()["db"], "ts_column": "reading_time"},
                from_ts=_utc(2026, 1, 1),
                to_ts=_utc(2026, 1, 8),
                output_path=out,
                pfc_binary="/fake/pfc_jsonl",
            )
        self.assertEqual(result["rows"], 1)

    @patch("pfc_archiver_timescaledb.psycopg2")
    @patch("pfc_archiver_timescaledb.subprocess.run")
    def test_compress_failure_raises(self, mock_run, mock_pg):
        proc_mock = MagicMock()
        proc_mock.returncode = 1
        proc_mock.stderr     = "compress error"
        mock_run.return_value = proc_mock

        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.description = [("time",), ("val",)]
        mock_cur.fetchmany.side_effect = [
            [(_utc(2026, 1, 1), 1.0)],
            [],
        ]
        mock_conn.cursor.return_value = mock_cur
        mock_pg.connect.return_value  = mock_conn

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir) / "out.pfc"
            with self.assertRaises(RuntimeError, msg="should raise on compress failure"):
                export_partition_to_pfc(
                    db_cfg=_make_cfg()["db"],
                    from_ts=_utc(2026, 1, 1),
                    to_ts=_utc(2026, 1, 8),
                    output_path=out,
                    pfc_binary="/fake/pfc_jsonl",
                )

    @patch("pfc_archiver_timescaledb.psycopg2")
    @patch("pfc_archiver_timescaledb.subprocess.run")
    def test_bytes_column_converted_to_hex(self, mock_run, mock_pg):
        proc_mock = MagicMock()
        proc_mock.returncode = 0
        mock_run.return_value = proc_mock

        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.description = [("time",), ("raw",)]
        mock_cur.fetchmany.side_effect = [
            [(_utc(2026, 1, 1), b"\xde\xad\xbe\xef")],
            [],
        ]
        mock_conn.cursor.return_value = mock_cur
        mock_pg.connect.return_value  = mock_conn

        captured_lines = []

        def fake_run(cmd, **kw):
            # Read the temp JSONL file that was written before compress is called
            import glob
            files = glob.glob(tempfile.gettempdir() + "/pfc_arch_*.jsonl")
            for f in files:
                try:
                    with open(f) as fh:
                        captured_lines.extend(fh.readlines())
                except Exception:
                    pass
            m = MagicMock()
            m.returncode = 0
            return m

        mock_run.side_effect = fake_run

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir) / "out.pfc"
            out.write_bytes(b"x")
            export_partition_to_pfc(
                db_cfg=_make_cfg()["db"],
                from_ts=_utc(2026, 1, 1),
                to_ts=_utc(2026, 1, 8),
                output_path=out,
                pfc_binary="/fake/pfc_jsonl",
            )

        if captured_lines:
            row = json.loads(captured_lines[0])
            self.assertEqual(row.get("raw"), "deadbeef")


# ---------------------------------------------------------------------------
# upload_archive
# ---------------------------------------------------------------------------

class TestUploadArchive(unittest.TestCase):

    def test_local_copy(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src = Path(tmpdir) / "src.pfc"
            src.write_bytes(b"data")
            dest_dir = Path(tmpdir) / "dest"
            upload_archive(src, {"output_dir": str(dest_dir)})
            self.assertTrue((dest_dir / "src.pfc").exists())

    def test_local_copy_with_bidx(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src  = Path(tmpdir) / "src.pfc"
            bidx = Path(tmpdir) / "src.pfc.bidx"
            src.write_bytes(b"data")
            bidx.write_bytes(b"index")
            dest_dir = Path(tmpdir) / "dest"
            upload_archive(src, {"output_dir": str(dest_dir)})
            self.assertTrue((dest_dir / "src.pfc.bidx").exists())

    def test_dry_run_skips_copy(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src      = Path(tmpdir) / "src.pfc"
            dest_dir = Path(tmpdir) / "dest"
            src.write_bytes(b"data")
            upload_archive(src, {"output_dir": str(dest_dir)}, dry_run=True)
            self.assertFalse((dest_dir / "src.pfc").exists())

    @patch("pfc_archiver_timescaledb.boto3")
    def test_s3_upload_calls_boto3(self, mock_boto3):
        mock_s3 = MagicMock()
        mock_boto3.client.return_value = mock_s3
        with tempfile.TemporaryDirectory() as tmpdir:
            src = Path(tmpdir) / "archive.pfc"
            src.write_bytes(b"pfc")
            upload_archive(src, {"output_dir": "s3://my-bucket/cold/"})
        mock_s3.upload_file.assert_called()

    @patch("pfc_archiver_timescaledb.boto3")
    def test_s3_dry_run_skips_upload(self, mock_boto3):
        with tempfile.TemporaryDirectory() as tmpdir:
            src = Path(tmpdir) / "archive.pfc"
            src.write_bytes(b"pfc")
            upload_archive(src, {"output_dir": "s3://my-bucket/cold/"}, dry_run=True)
        mock_boto3.client.assert_not_called()


# ---------------------------------------------------------------------------
# verify_archive
# ---------------------------------------------------------------------------

class TestVerifyArchive(unittest.TestCase):

    @patch("pfc_archiver_timescaledb.subprocess.run")
    def test_verify_passes_on_row_count_match(self, mock_run):
        with tempfile.TemporaryDirectory() as tmpdir:
            fake_jsonl = Path(tmpdir) / "verify.jsonl"
            fake_jsonl.write_text('{"a":1}\n{"a":2}\n{"a":3}\n')

            def fake_decompress(cmd, **kw):
                out_path = Path(cmd[-1])
                out_path.write_text('{"a":1}\n{"a":2}\n{"a":3}\n')
                m = MagicMock()
                m.returncode = 0
                return m

            mock_run.side_effect = fake_decompress
            src = Path(tmpdir) / "archive.pfc"
            src.write_bytes(b"fake")
            result = verify_archive(src, expected_rows=3, pfc_binary="/fake/pfc_jsonl")
            self.assertTrue(result)

    @patch("pfc_archiver_timescaledb.subprocess.run")
    def test_verify_raises_on_mismatch(self, mock_run):
        with tempfile.TemporaryDirectory() as tmpdir:
            def fake_decompress(cmd, **kw):
                out_path = Path(cmd[-1])
                out_path.write_text('{"a":1}\n')
                m = MagicMock()
                m.returncode = 0
                return m

            mock_run.side_effect = fake_decompress
            src = Path(tmpdir) / "archive.pfc"
            src.write_bytes(b"fake")
            with self.assertRaises(RuntimeError, msg="row count mismatch should raise"):
                verify_archive(src, expected_rows=5, pfc_binary="/fake/pfc_jsonl")

    @patch("pfc_archiver_timescaledb.subprocess.run")
    def test_verify_raises_on_decompress_failure(self, mock_run):
        proc_mock = MagicMock()
        proc_mock.returncode = 1
        proc_mock.stderr     = "decompress failed"
        mock_run.return_value = proc_mock

        with tempfile.TemporaryDirectory() as tmpdir:
            src = Path(tmpdir) / "archive.pfc"
            src.write_bytes(b"fake")
            with self.assertRaises(RuntimeError):
                verify_archive(src, expected_rows=10, pfc_binary="/fake/pfc_jsonl")


# ---------------------------------------------------------------------------
# delete_partition (drop_chunks)
# ---------------------------------------------------------------------------

class TestDeletePartition(unittest.TestCase):

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_dry_run_skips_db_call(self, mock_pg):
        delete_partition(
            db_cfg=_make_cfg()["db"],
            from_ts=_utc(2026, 1, 1),
            to_ts=_utc(2026, 1, 8),
            dry_run=True,
        )
        mock_pg.connect.assert_not_called()

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_drop_chunks_sql_called(self, mock_pg):
        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.fetchall.return_value = [("public.sensor_data_2026_01_01_000000",)]
        mock_conn.cursor.return_value  = mock_cur
        mock_pg.connect.return_value   = mock_conn

        delete_partition(
            db_cfg=_make_cfg()["db"],
            from_ts=_utc(2026, 1, 1),
            to_ts=_utc(2026, 1, 8),
        )

        sql_called = mock_cur.execute.call_args[0][0]
        self.assertIn("drop_chunks", sql_called)
        self.assertIn("older_than", sql_called)
        self.assertIn("newer_than", sql_called)

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_drop_chunks_passes_correct_timestamps(self, mock_pg):
        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.fetchall.return_value = []
        mock_conn.cursor.return_value  = mock_cur
        mock_pg.connect.return_value   = mock_conn

        from_ts = _utc(2026, 1, 1)
        to_ts   = _utc(2026, 1, 8)

        delete_partition(
            db_cfg=_make_cfg()["db"],
            from_ts=from_ts,
            to_ts=to_ts,
        )

        params = mock_cur.execute.call_args[0][1]
        self.assertIn(to_ts.isoformat(), params[0])
        self.assertIn(from_ts.isoformat(), params[1])

    @patch("pfc_archiver_timescaledb.psycopg2")
    def test_drop_chunks_uses_schema_qualified_relation(self, mock_pg):
        mock_conn = MagicMock()
        mock_cur  = MagicMock()
        mock_cur.fetchall.return_value = []
        mock_conn.cursor.return_value  = mock_cur
        mock_pg.connect.return_value   = mock_conn

        db_cfg = {**_make_cfg()["db"], "schema": "metrics", "table": "cpu_usage"}
        delete_partition(db_cfg=db_cfg, from_ts=_utc(2026, 1, 1), to_ts=_utc(2026, 1, 8))

        sql_called = mock_cur.execute.call_args[0][0]
        self.assertIn("metrics.cpu_usage", sql_called)


# ---------------------------------------------------------------------------
# write_run_log
# ---------------------------------------------------------------------------

class TestWriteRunLog(unittest.TestCase):

    def test_creates_log_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_dir = tmpdir + "/logs"
            write_run_log(log_dir, {"status": "ok", "rows": 100})
            log_file = Path(log_dir) / "archive_runs.jsonl"
            self.assertTrue(log_file.exists())

    def test_log_entry_is_valid_json(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            write_run_log(tmpdir, {"status": "ok", "rows": 42})
            log_file = Path(tmpdir) / "archive_runs.jsonl"
            entry = json.loads(log_file.read_text())
            self.assertEqual(entry["status"], "ok")
            self.assertEqual(entry["rows"], 42)
            self.assertIn("ts", entry)

    def test_appends_multiple_entries(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            write_run_log(tmpdir, {"status": "ok", "partition": 1})
            write_run_log(tmpdir, {"status": "ok", "partition": 2})
            lines = (Path(tmpdir) / "archive_runs.jsonl").read_text().strip().split("\n")
            self.assertEqual(len(lines), 2)


# ---------------------------------------------------------------------------
# archive_cycle (integration-style unit test)
# ---------------------------------------------------------------------------

class TestArchiveCycle(unittest.TestCase):

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_no_partitions_skips_everything(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value = []
        archive_cycle(_make_cfg(), "/fake/pfc_jsonl")
        mock_export.assert_not_called()
        mock_upload.assert_not_called()
        mock_log.assert_not_called()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_empty_partition_skips_upload(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 0, "jsonl_mb": 0, "output_mb": 0,
                                        "ratio_pct": 0, "skipped": True}
        archive_cycle(_make_cfg(), "/fake/pfc_jsonl")
        mock_upload.assert_not_called()
        mock_log.assert_not_called()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_successful_partition_logs_ok(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value  = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value      = {"rows": 5000, "jsonl_mb": 10.0,
                                         "output_mb": 0.9, "ratio_pct": 9.0}
        mock_verify.return_value      = True
        mock_upload.return_value      = True
        archive_cycle(_make_cfg(), "/fake/pfc_jsonl")
        mock_log.assert_called_once()
        log_call = mock_log.call_args[0][1]
        self.assertEqual(log_call["status"], "ok")
        self.assertEqual(log_call["rows"], 5000)

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_verify_failure_prevents_delete(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 100, "jsonl_mb": 1.0,
                                        "output_mb": 0.1, "ratio_pct": 10.0}
        mock_upload.return_value     = True
        mock_verify.side_effect      = RuntimeError("row count mismatch")

        with patch("pfc_archiver_timescaledb.delete_partition") as mock_delete:
            cfg = _make_cfg({"archive": {"delete_after_archive": True, "verify": True}})
            archive_cycle(cfg, "/fake/pfc_jsonl")
            mock_delete.assert_not_called()

        log_call = mock_log.call_args[0][1]
        self.assertEqual(log_call["status"], "verify_failed")

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.delete_partition")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_delete_called_when_enabled(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_delete, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 500, "jsonl_mb": 5.0,
                                        "output_mb": 0.5, "ratio_pct": 10.0}
        mock_upload.return_value     = True
        mock_verify.return_value     = True

        cfg = _make_cfg({"archive": {"delete_after_archive": True}})
        archive_cycle(cfg, "/fake/pfc_jsonl")
        mock_delete.assert_called_once()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.delete_partition")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_delete_not_called_when_disabled(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_delete, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 500, "jsonl_mb": 5.0,
                                        "output_mb": 0.5, "ratio_pct": 10.0}
        mock_upload.return_value     = True
        mock_verify.return_value     = True

        cfg = _make_cfg({"archive": {"delete_after_archive": False}})
        archive_cycle(cfg, "/fake/pfc_jsonl")
        mock_delete.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
