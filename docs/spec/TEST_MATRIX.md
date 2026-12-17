# Floorist Test Mapping — what exists vs what we need to match

## Floorist Python exporter (`floorist/tests/`) — AT LEAST MATCH THIS

### `test_floorist.py` (integration, needs the PostgreSQL + MinIO stack from `tests/templates`)
| Test | Covers | Match needed in Go |
|------|--------|-------------------|
| test_unset_s3_credentials (param key) | config validation AWS_* | unit `TestValidateConfig` |
| test_invalid_s3_credentials | s3 auth fail | unit mock S3 |
| test_unset_s3_bucket | config AWS_BUCKET | unit |
| test_missing_s3_bucket | S3 bucket not found | unit |
| test_missing_pg_credentials | config POSTGRES_* | unit |
| test_invalid_pg_credentials | DB auth fail | unit |
| test_invalid_pg_database | DB not found | unit |
| test_unset_floorplan / test_missing_floorplan | config FLOORPLAN_FILE | unit |
| test_floorplan_undefined_aws_endpoint | config AWS_ENDPOINT optional | unit |
| test_empty_floorplan | yaml load empty | unit |
| test_invalid_floorplan | yaml bad | unit |
| test_floorplan_without_query / without_prefix | spec F3/F4 validation | unit + CRD webhook |
| test_floorplan_with_invalid_query | SQL syntax error → SystemExit 1 | unit (query parse) |
| test_floorplan_with_invalid_prefix | S3 prefix XMinioInvalidObjectName | unit |
| test_floorplan_with_multiple_dumps | 2 queries → 2 prefixes | unit + integration |
| test_floorplan_with_large_result (1M rows → 1000 objects) | chunksize streaming | unit + integration (pgx streaming vs pandas) |
| test_floorplan_with_custom_chunksize (1000→77) | F5 chunksize | unit |
| test_floorplan_with_zero_chunksize (1 object) | F5 0→None | unit |
| test_floorplan_with_one_failing_dump | E5 partial fail exit 1 | unit |
| test_floorplan_with_empty_dataset | E4 empty → put_object marker | unit |
| test_floorplan_valid (3 rows) | happy path | unit |

### `test_floorist_standalone.py` (mocked, no infra) — 24 tests
| Suite | Count | Covers |
|-------|-------|--------|
| TestIsRetryableDbError | 8 | E5 retryable patterns SerializationFailure/conflict/PendingRollback/invalid vs non-retryable |
| TestS3CleanupFailure | 1 | E5 S3 cleanup fail aborts |
| TestRetryIntegration | 4 | E5 single retry, mid-chunk retry, exhausted, multiple dumps with one retry |
| TestS3BucketFallback | 3 | S3 list_directories AccessDenied trailing slash fallback |
| TestTransactionIsolation | 1 | E5 commit per query |
| TestWriteParquetEmptyResult | 3 | E4 bucket with embedded prefix vs simple |

**→ Go must replicate all ~45 cases as `go test ./... -coverprofile cover.out` with `envtest` where needed.**

## Floorist-operator (`molecule/default/`)
| Test | Status |
|------|--------|
| `floorplan_test.yml` creates `metrics_v1alpha1_floorplan.yaml` waits `Successful` | ✅ but `assert: that: false FIXME` — no real assertions |
| lint `yamllint` + `ansible-lint` | ✅ |
| No unit for O2 allocator, O6 image, F7 suspend | ❌ gap |

## Current state of the Go test suite

Unit and envtest tests run through `make test` (`go test -race -count=1 ./...` excluding e2e);
`make coverage-gate` enforces per-package floors for `internal/exporter` and
`internal/controller`. The e2e suite (`test/e2e`) deploys the real image into a kind cluster and
is run by `make test-e2e`.

One test is opt-in because it needs an object store: `TestS3Integration` in
`internal/exporter/exporter_test.go`. Run it with

```bash
docker run --rm -p 4566:4566 -e SERVICES=s3 localstack/localstack:4 &
FLOORIST_INTEGRATION=1 make test-integration   # FLOORIST_S3_ENDPOINT defaults to :4566
```

It covers what the fake client cannot: endpoint normalisation, path-style addressing, the
multipart uploader, the object layout on the server and the zero-byte empty-result marker.

