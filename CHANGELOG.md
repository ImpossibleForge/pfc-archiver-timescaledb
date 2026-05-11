# Changelog — pfc-archiver-timescaledb

## v0.1.0 — 2026-05-11

Initial release.

- Autonomous archive daemon for TimescaleDB via PostgreSQL wire protocol (port 5432)
- Full archive cycle: SCAN → EXPORT → COMPRESS → UPLOAD → VERIFY → DELETE → LOG
- Delete via TimescaleDB-native `drop_chunks()` — far more efficient than row-level DELETE
- `newer_than` + `older_than` range targeting for precise per-partition chunk removal
- Local storage and S3 output support
- Dry-run and --once modes
- Configurable retention window and partition size (default: 7 days to match TimescaleDB chunk_time_interval)
- Row-count verification before optional delete
- TOML-based configuration
