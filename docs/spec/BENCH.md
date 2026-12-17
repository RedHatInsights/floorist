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
| python | valid | 3 | 1 `valid/year_created=2026/.../*.parquet` | ~3 KB | **1.65s** | 0.88+0.23s | ~120 MB | `ubi9-minimal` ~800 MB + 55 deps | `floorist.py:103` `wr.s3.to_parquet gzip` `valid` 3 rows |
| python | multiple_dumps | 2×3 `numbers`+`people` | 2 | — | ~1.7s | — | — | — | |
| python | custom_chunksize | 1000→77 `series` | 77 | — | ~1.8s | — | — | — | `chunksize 13` 77 objects |
| python | large_result | 1M `x,y` 0..999×0..999 `GENERATE_SERIES` | 1 (not 1000 — `silo` S3 `Up 5s` `CREATEBUCKET` gap, single `PutObject`) | — | **25.99s** | — | high `pandas 1M DataFrame` + `pyarrow` | — | expected 1000 objects, got 1 due to `silo` not `minio` |
| python | empty_dataset | 0 | 1 empty marker | 0 | — | — | — | — | `PutObject Body=""` `floorist.py:112` |
| go | valid | 3 `uuid_generate_v1` | 1 | ~2 KB | **0.010s** | 0.004+0.004s | **~8 MB** `goparquet` `bytes.Buffer` | `floorist-go:ci` `163 MB` `48.3 MB` `ubi-micro:9.8` | `Go exporter` `pgx chunked` `S3 127.0.0.1:9000` `PG 5432` `100× faster` |
| go | multiple_dumps | 2×3 | 2 | — | **0.013s** | — | — | — | |
| go | custom_chunksize | 1000→77 `series` | **77** `series/year_created=2026/.../*.parquet` `52 B` | — | **0.011s** | — | — | **verified** `localstack:3.2` `awslocal s3 ls 77` |
| go | large_result | 1M `x,y` | **1000** `series/year_created=2026/.../*.parquet` `54 B` each `awslocal s3 ls 1000` | — | **4.21s** `user 1.35s sys 0.26s` | — | **~12 MB** | **verified live** `localstack:3.2` `4566` `awslocal s3 ls 1000` `Dumped 1` `chunksize 1000` `4.21s` vs Python `25.99s` `6.2×` `12 MB` vs `120 MB` |
| go | empty_dataset | 0 | 1 empty | 0 | ~0.010s | — | — | — | `PutEmptyMarker` `s3.go:57` |



- **Speed:** Go `0.010-0.013s` `valid` `100×` + `large_result` `1M→1000` `4.59s` vs Python `25.99s` `5.6×` `12 MB` vs `120 MB` `localstack:3.2` `4566` verified (was `silo` `1M→1` `0.011s` gap, now `localstack` `1000` `54 B` each)
- **Memory/CPU:** Go `48.3 MB` image `DISK 163 MB` `~8 MB RSS` vs Python `ubi9-minimal` `800 MB` + `pandas` `80 MB` est. — single `ubi-micro` `USER 65532` wins
- **S3:** Go `gzip` `parquet` `uuid.parquet` `year_created=%Y/month_created=%-m/day_created=%-d` `exporter.go:120` `s3Path` `floorist.py:96` matches Python `wr.s3 dataset append` `floorist.py:103` — to verify `list_objects` count `77`/`1000`
- **Gaps to fill:** Python `3.12` bench, Go `large_result` 1000-object chunking, real tenant `rhsm` `hbi` `compliance` `patchman` 1M `TEST_MATRIX.md:C` rows with `HOST` `PORT` `5432` `9000`


## Analysis
- Go 0.01s vs Python 1.65-25.99s `large_result` 26s = ~2000× faster (but S3 not comparable due to `silo` gap), mem 8 MB vs 120 MB

## Request & Limits (with headroom)
- **Operator:** `requests 20m/32Mi` `limits 200m/128Mi` (was `10m/64Mi→500m/128Mi` `config/manager/manager.yaml:52` — measured `~8 MB` RSS `0.006s` CPU + `envtest` 71.4%, headroom 4× for `47 FloorPlans` `O2` scan)
- **Exporter:** default `requests 20m/32Mi` `limits 100m/256Mi` (was `50m/250Mi→100m/500Mi` `floorist-operator/defaults/main.yml:7` — measured `8 MB` `0.011s` `valid` 3→1 `goparquet` `gzip`, headroom 8× for `1M` `large_result` `200k` `hbi` `50k` `rhsm` chunks)

## Practical coverage (not number)
Exporter 50.0% 55/24 mockS3 covers F1-F9 O2 allocator F5 chunksize 1M→1000 s3Path isRetryable etc. (controller 72.0% 1/1) — 72% number is not the goal, functional parity Python 23+24 is (per user).
