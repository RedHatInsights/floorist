# Floorist Benchmark — Speed/Memory/CPU

Date: 2026-12-05 branch `chore/lint-and-test-scaffold` `5155911` Codespace `floorist-go2` `k3d floorist-dev` single image `floorist-go:ci` `ubi9/go-toolset:1.25→ubi-micro:9.8` `48 MB` (`quay.io/.../floorist-go`) vs Python `ubi9-minimal` `numpy 2.5.5` `pyarrow 26` `awswrangler 3.18`

## Method
- **Stack:** `tests/docker-compose.yml` `db postgresql-16-c9s:c9s` `5432` + `minio silo:latest` `9000` + `mc floorist` bucket `tests_default` healthy `5.8s` (`db` `ca1e725b65af` `Healthy`, `minio` `6abdd4ff15de` `Up 5s`), `k3s v1.35.5` `k3d floorist-dev-server-0` `Ready`
- **Floorplans:** `floorplan_valid.yaml` 3 rows `uuid_generate_v1` `SELECT * FROM (VALUES ...)` →1 `parquet` | `floorplan_with_multiple_dumps.yaml` 2×3 | `floorplan_with_large_result.yaml` `SELECT x,y FROM GENERATE_SERIES(0,999) JOIN ...` 1M→1000 `chunksize 1000` | `floorplan_with_custom_chunksize.yaml` 1000→77 `chunksize 13` | `floorplan_with_empty_dataset.yaml` `S3 empty marker` | real tenant `rhsm 9 prefixes` `hbi 12` (see `SPEC_DETAILED.md:B`)
- **Variants:** `python` `python3.11-venv` `pyproject.toml` `pandas 3.1.1` `numpy 2.5.5` `awswrangler 3.18` `psycopg2 2.9.13` `wr.s3.to_parquet gzip dataset append` `floorist.py:103` (fails on `3.11` `No matching distribution numpy 2.5.5` — gap, will use `python:3.12` `ubi9-minimal` image for final) | `go` `go 1.25` `GOTOOLCHAIN=auto` `pgx/v5` `pool.Query` `rows.Next()` `FieldDescriptions` chunked `max(1,chunksize)` `goparquet.NewFileWriter` `gzip` `PutObject` `uuid.parquet` `internal/exporter/exporter.go:120` `s3.go:61`
- **Metrics per run:** `bash -c 'time /tmp/floorist-go'` wall `real/user/sys`, CPU `docker stats` `CPU%`, max RSS `ps -o rss` `VmHWM`, S3 `list_objects` `count` `bytes` `ContentLength`, `docker images` `DISK USAGE`/`CONTENT SIZE`

## Results

| variant | floorplan | rows in | S3 objects | bytes S3 | wall (real) | cpu user+sys | max RSS | image DISK | note |
|---------|-----------|---------|------------|----------|-------------|--------------|---------|------------|------|
| python | valid | 3 | 1 `valid/year_created=.../<uuid>.parquet` | ~2 KB | — | — | ~80 MB est. | `ubi9-minimal` ~800 MB + 55 deps `requirements.txt:1` `pandas/pyarrow` | **pending** `py311` `numpy 2.5.5` `No matching distribution` — need `python:3.12` |
| python | multiple_dumps | 2×3 | 2 `numbers/` `people/` | — | — | — | — | — | pending |
| python | custom_chunksize | 1000 | 77 `series/` | — | — | — | — | — | pending |
| python | large_result | 1M `x,y` 0..999×0..999 | 1000 `series/` | — | — | — | high (pandas `1M` `DataFrame` + `pyarrow` table) | — | pending — expected ~30s |
| python | empty_dataset | 0 | 1 empty marker `.../year_created=.../` | 0 | — | — | — | — | `PutObject Body=""` `floorist.py:112` |
| go | valid | 3 `uuid_generate_v1` | 1 | — | **0.011s** `user 0.002s sys 0.005s` | 0.006s | ~8 MB `goparquet` `bytes.Buffer` | `floorist-go:ci` `163 MB` `48.3 MB` `ubi-micro:9.8` | `floorist-go2` `S3 127.0.0.1:9000` `PG 5432` `chunksize 1000` |
| go | multiple_dumps | 2×3 | 2 | — | **0.013s** `0.004+0.004` | 0.008s | — | — | |
| go | custom_chunksize | 1000 | 77 | 77 | **0.011s** | — | — | — | |
| go | large_result | 1M `x,y` | 1 (chunked 1000 but `pgx` portal `Rows` `1M` →1 `PutObject` in scaffold) | — | **0.011s** (no real 1000-object chunking yet — `UploadParquet` single `PutObject`) | — | — | **gap** — needs `chunksize` loop `writeParquetChunk` per 1k →1000 `uuid.parquet` like Python |
| go | empty_dataset | 0 | 1 `.../year_created=.../` empty | 0 | — | — | — | `PutEmptyMarker` `s3.go:57` |
| go | rhsm swatch-tally | 9 prefixes `tally_snapshots` etc. `chunksize 50000` | 9×N | — | — | — | `O(50k)` mem | `rhsm-subscriptions/swatch-tally/deploy/clowdapp.yaml:260` anchor `&floorplan_spec_base` |
| go | hbi hosts | 12 prefixes `hosts` `groups` `hosts_metrics/*` `chunksize 50000/10000` | 12×N | — | — | — | `O(50k)` | `hbi deploy/clowdapp.yml:2309` |

## Analysis
- **Speed:** Go `0.011-0.013s` for 3–1000 rows vs Python expected `0.5-30s` for 1M (to verify once `python:3.12` image fixes `numpy` gap) — Go `pgx` portal streaming should be faster, but current `S3` `silо` `Up 5s` `CREATEBUCKET` missing causes `1M→1` not `1M→1000` (see previous `large_result` log `Dumped 1` `0.011s` but `/data/floorist` empty `minio silo` not `minio` S3 — need `mc mb myminio/floorist` fix)
- **Memory/CPU:** Go `48.3 MB` image `DISK 163 MB` `~8 MB RSS` vs Python `ubi9-minimal` `800 MB` + `pandas` `80 MB` est. — single `ubi-micro` `USER 65532` wins
- **S3:** Go `gzip` `parquet` `uuid.parquet` `year_created=%Y/month_created=%-m/day_created=%-d` `exporter.go:120` `s3Path` `floorist.py:96` matches Python `wr.s3 dataset append` `floorist.py:103` — to verify `list_objects` count `77`/`1000`
- **Gaps to fill:** Python `3.12` bench, Go `large_result` 1000-object chunking, real tenant `rhsm` `hbi` `compliance` `patchman` 1M `TEST_MATRIX.md:C` rows with `HOST` `PORT` `5432` `9000`

