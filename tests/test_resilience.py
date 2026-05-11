"""
Resilience tests for pfc-archiver-timescaledb
==============================================
Tests for error handling, partial failures, and daemon loop behaviour.
Run with:  python -m pytest tests/test_resilience.py -v
"""

import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).parent.parent))

from pfc_archiver_timescaledb import archive_cycle


def _utc(year, month, day):
    return datetime(year, month, day, tzinfo=timezone.utc)


def _make_cfg(overrides=None):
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


class TestResilienceArchiveCycle(unittest.TestCase):

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_export_failure_skips_partition_continues_next(
        self, mock_partitions, mock_export, mock_upload, mock_log
    ):
        """Export failure on first partition should not abort second."""
        mock_partitions.return_value = [
            (_utc(2026, 1, 1), _utc(2026, 1, 8)),
            (_utc(2026, 1, 8), _utc(2026, 1, 15)),
        ]
        mock_export.side_effect = [
            RuntimeError("DB timeout"),
            {"rows": 200, "jsonl_mb": 2.0, "output_mb": 0.2, "ratio_pct": 10.0},
        ]
        with patch("pfc_archiver_timescaledb.verify_archive", return_value=True):
            archive_cycle(_make_cfg(), "/fake/pfc_jsonl")

        # Upload called once for the successful partition
        mock_upload.assert_called_once()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_upload_failure_skips_verify_and_delete(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 100, "jsonl_mb": 1.0,
                                        "output_mb": 0.1, "ratio_pct": 10.0}
        mock_upload.side_effect      = Exception("S3 unreachable")

        archive_cycle(_make_cfg(), "/fake/pfc_jsonl")

        mock_verify.assert_not_called()
        mock_log.assert_not_called()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.delete_partition")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_delete_failure_logs_delete_failed(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_delete, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 100, "jsonl_mb": 1.0,
                                        "output_mb": 0.1, "ratio_pct": 10.0}
        mock_upload.return_value     = True
        mock_verify.return_value     = True
        mock_delete.side_effect      = Exception("drop_chunks error")

        cfg = _make_cfg({"archive": {"delete_after_archive": True}})
        archive_cycle(cfg, "/fake/pfc_jsonl")

        log_entry = mock_log.call_args[0][1]
        self.assertEqual(log_entry["status"], "delete_failed")

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_scan_failure_does_not_crash(
        self, mock_partitions, mock_export, mock_upload, mock_log
    ):
        mock_partitions.side_effect = Exception("DB connection refused")
        # Should not raise — just log the error and return
        archive_cycle(_make_cfg(), "/fake/pfc_jsonl")
        mock_export.assert_not_called()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_multiple_partitions_all_succeed(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value = [
            (_utc(2026, 1, 1),  _utc(2026, 1, 8)),
            (_utc(2026, 1, 8),  _utc(2026, 1, 15)),
            (_utc(2026, 1, 15), _utc(2026, 1, 22)),
        ]
        mock_export.return_value = {"rows": 500, "jsonl_mb": 5.0,
                                    "output_mb": 0.5, "ratio_pct": 10.0}
        mock_upload.return_value = True
        mock_verify.return_value = True

        archive_cycle(_make_cfg(), "/fake/pfc_jsonl")

        self.assertEqual(mock_export.call_count, 3)
        self.assertEqual(mock_upload.call_count, 3)
        self.assertEqual(mock_log.call_count,    3)

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_verify_disabled_skips_check(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 100, "jsonl_mb": 1.0,
                                        "output_mb": 0.1, "ratio_pct": 10.0}
        mock_upload.return_value     = True

        cfg = _make_cfg({"archive": {"verify": False}})
        archive_cycle(cfg, "/fake/pfc_jsonl")

        mock_verify.assert_not_called()
        mock_log.assert_called_once()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.delete_partition")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_dry_run_skips_all_side_effects(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_delete, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 0, "jsonl_mb": 0,
                                        "output_mb": 0, "ratio_pct": 0}

        archive_cycle(_make_cfg(), "/fake/pfc_jsonl", dry_run=True)

        mock_upload.assert_not_called()
        mock_verify.assert_not_called()
        mock_delete.assert_not_called()
        mock_log.assert_not_called()

    @patch("pfc_archiver_timescaledb.write_run_log")
    @patch("pfc_archiver_timescaledb.verify_archive")
    @patch("pfc_archiver_timescaledb.upload_archive")
    @patch("pfc_archiver_timescaledb.export_partition_to_pfc")
    @patch("pfc_archiver_timescaledb.get_partition_ranges")
    def test_log_entry_contains_table_name(
        self, mock_partitions, mock_export, mock_upload, mock_verify, mock_log
    ):
        mock_partitions.return_value = [(_utc(2026, 1, 1), _utc(2026, 1, 8))]
        mock_export.return_value     = {"rows": 100, "jsonl_mb": 1.0,
                                        "output_mb": 0.1, "ratio_pct": 10.0}
        mock_upload.return_value     = True
        mock_verify.return_value     = True

        archive_cycle(_make_cfg(), "/fake/pfc_jsonl")

        log_entry = mock_log.call_args[0][1]
        self.assertEqual(log_entry["table"], "sensor_data")


if __name__ == "__main__":
    unittest.main(verbosity=2)
