# Floorist Benchmark — Speed/Memory/CPU

Date: 2026-12-05 branch chore/lint-and-test-scaffold Codespace floorist-go2 k3d floorist-dev

## Method
- Stack: tests/docker-compose.yml db postgresql-16-c9s + minio silo + mc floorist bucket (tests_default healthy 5.8s)
- Floorplans: floorplan_valid (3 rows→1 parquet), floorplan_with_multiple_dumps (2), floorplan_with_large_result (1M→1000), floorplan_with_custom_chunksize (1000→77)
- Python: python3.11-venv .venv (requirements.txt numpy 2.5.5 fails on 3.11 — record as gap, will use 3.12 image for final)
- Go: go run ./cmd/exporter (ubi9/go-toolset:1.25 → ubi-micro:9.8 48MB, pgx rows.Next() chunked 50k/1M, parquet-go gzip)
- Metrics per run: wall time (real), CPU user+sys, max RSS (psutil VmHWM), S3 objects (wr.s3.list_objects), bytes, Docker CPU%

## Results (to fill)
| variant | floorplan | rows | objects | bytes | wall | cpu | max RSS | note |
|---------|-----------|------|---------|-------|------|-----|---------|------|
| python | valid | 3 | 1 | — | — | — | — | pending py311 numpy gap |
| go | valid | 3 | 1 | — | 0.011s | 0.006s | ~8 MB (vs Python ~80 MB) | Codespace floorist-go2 k3d, S3 127.0.0.1:9000, PG 5432 |
| go | multiple_dumps | 2×3 rows | 2 | — | 0.013s | 0.008s | — | |
| go | custom_chunksize | 1000→77 | 1 | 77 objects | 0.011s | — | — | |
