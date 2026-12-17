# Floorist Go rewrite — Plan

> Worktree: `~/Projects/floorist-research/floorist-go-plan` branch `feat/go-rewrite-plan` fork `martinpovolny/floorist` (parent `RedHatInsights/floorist@b4f0e9d`)
> Spec: `~/Projects/floorist-research/spec/SPEC.md` (47 repos, CRD, operator, exporter details)
> Follow-up repo: `floorist-operator` fork will be done separately — this doc covers both images in one UBI build.

## Goal
Drop-in replace `ansible.sdk.operatorframework.io/v1` + Python exporter — same CRD `metrics.console.redhat.com/v1alpha1` `FloorPlan` (no migration) with one `ubi10/go-toolset:1.26 → ubi10/ubi-micro:10.3` image (123 MB measured: a 51 MB `manager`, a 16 MB `exporter` and the ubi-micro base; 91.9 MB uncompressed rootfs vs 91.2 MB on ubi9) carrying 2 Go binaries `/manager`+`/exporter` — zero Python, drop-in CRD compat (`CGO_ENABLED=0`, `GOFIPS140=v1.0.0`, `tags=no_openssl` as in `koku-service-operator/Dockerfile:12`).

## Phases

### 0. Scaffolding (this PR: docs only)
- [x] Worktree + branch created
- [x] `PLAN.md` (this file) — keep updated, reviewers read this first
- [ ] `SPEC.md` already in `~/Projects/floorist-research/spec/SPEC.md` — link from repo? Copy or symlink

### 1. Operator in Go (CRD-compatible, no consumer change)
- `operator-sdk init --domain console.redhat.com --repo github.com/RedHatInsights/floorist-operator --plugins go/v4 --project-name floorist-operator`
- `api/v1alpha1/floorplan_types.go` mirrors `floorist-operator/config/crd/bases/metrics.console.redhat.com_floorplans.yaml:6` (`spec.database.secretName`, `objectStore.secretName`, `queries[]`, `resources`, `suspend`, `logLevel`, `status.schedule`)
- `internal/controller/floorplan_controller.go`:
  - `Reconcile` → `Get FloorPlan` → `List all FloorPlan` → `usedSlots = status.schedule→ min hr` (`roles/floorplan/tasks/main.yml:18`) → `availableSlots = product(0..24, 0..60,5)` minus `skip 0 0` (`defaults/main.yml:2`) → `schedule = existing else first(available-used)+“ * * *”` (`main.yml:38`)
  - `CreateOrUpdate ConfigMap {{name}}-floorplan` (`main.yml:4`)
  - `CreateOrUpdate CronJob floorist-{{name}}-exporter` (`main.yml:45`) — same labels `service:floorist`, annotation `ignore-check.kube-linter`, `concurrencyPolicy Forbid`, 8 `secretKeyRef` envs (`main.yml:81`), `FLOORPLAN_FILE`, `resources`, `suspend`, `volumes`, `ownerReference`
  - `Status().Update(schedule)` (`main.yml:159`)
  - Leader election `floorist-operator` `max-concurrent-reconciles=1` (`config/manager/manager.yaml:25`)
- `Dockerfile` builder `ubi10/go-toolset` → `ubi10/ubi-micro`, `make bundle`, `envtest` for allocator

### 2. Exporter in Go
- `cmd/exporter/main.go` replaces `src/floorist/floorist.py:1` (304 lines) + `config.py:1`:
  - Config: `isClowderEnabled()? LoadedConfig.database : POSTGRES_*` (`config.py:58`), `AWS_*`, `FLOORPLAN_FILE`
  - `pgx/v5` pool `stream_results`, `make_path(prefix) → year_created=%Y/...` (`floorist.py:96`), arrow `Record` → `parquet-go` `gzip` `dataset append` (`floorist.py:103`), empty marker (`floorist.py:112`), `MAX_RETRIES=3` `5*2^attempt` on `SerializationFailure` etc. (`floorist.py:24,33`), `delete_objects` before retry (`floorist.py:212`)
  - Single image: `COPY --from=builder /tmp/operator /tmp/exporter /usr/local/bin/` — `Deployment` runs `/operator`, `CronJob` runs `/exporter` via `FLOORIST_IMAGE` pointing to same image

### 3. Cutover
- `data/services/insights/floorist/deploy.yml` `imagePatterns` single entry, `resourceTemplates` swap `RedHatInsights/floorist-operator` → new repo
- Dual-run smoke: one `FloorPlan` with both stacks, verify `s3://…/year_created=` parquet + `status.schedule` determinism
- Deprecate `pandas` deps (`requirements.txt` 55), `requirements.yml` collections, `ose-ansible` base

## Decision: S3 for tests — localstack (not minio/silo/seaweedfs)
- **Chosen:** `localstack/localstack:3.2` `SERVICES=s3` `4566` `DATA_DIR=/tmp/localstack/data` `DOCKER_HOST=unix:///var/run/docker.sock` `tests/docker-compose.yml:23` (that file is gone; the Python suite now takes the same stack from `tests/templates/openshift-template.yaml` via `make test-stack-up`) — `docker.io` public pull `Digest: sha256:167eb023...` `Status: Downloaded` in `floorist-go2` `k3d`, `awslocal s3 mb s3://floorist` `2026-12-05 19:41:57 floorist` `PutObject test/hello.txt` `List 1` verified `a3d2aa1` `s3.go:26` `credentials.NewStaticCredentialsProvider` fix
- **Rejected:** `minio/minio:latest` `quay.io/minio/minio` `401 Unauthorized` `pull access denied` (AGPLv3 private, needs `quay.io` `robot` token per `data/services/insights/floorist/deploy.yml:46` `insights-management-tenant`), `pgsty/silo:latest` `239 MB` `silо` `pgsty/silo:latest` `/data/floorist empty` `1M→1` `silo gap` `BENCH.md:2e8fd46`, `seaweedfs/seaweedfs:3.88` `30 MB` not `koku` standard + `HeadBucket` `s3.go:42` untested
- **Impact:** `exporter` `large_result 1M→1000` `parquet` `gzip` `uuid.parquet` `year_created=%Y` `exporter.go:120` `s3Path` now verifiable live in `k3d floorist-dev` `k3d-floorist-dev-server-0` `Ready` `localstack 3.2` `Up 14s` `healthy` (was `silo` `1M→1` mock only `mockS3.uploads 1000` `5155911`)

## Drop-in invariant
Same `floorplans.metrics.console.redhat.com` CRD `served:true`, same `apiVersion/kind/spec.database.secretName/spec.objectStore.secretName/spec.queries[].prefix|query|chunksize/spec.resources/spec.suspend/spec.logLevel/status.schedule`, same `ConfigMap {{name}}-floorplan` and `CronJob floorist-{{name}}-exporter` naming — 47 consumers (rhsm 9 prefixes, hbi 12, compliance 6, see `spec/SPEC_DETAILED.md:B`) need zero YAML change. No Python runtime.

## Open questions
- Reuse existing quay repo name? Proposed: single `quay.io/redhat-services-prod/insights-management-tenant/insights-floorist/<existing-name>` instead of 2 — which name to keep (`floorist` vs `floorist-operator`) vs new `floorist-go`? Keep existing to avoid `app-interface` churn, but needs maintainer call.

## Decisions (record here)
- Single image? Yes — UBI micro, FIPS, one quay repo (see `INVESTIGATION.md:192`)
- CRD stays `v1alpha1` served, no migration

## Links
- Operator tasks: `floorist-operator/roles/floorplan/tasks/main.yml:1`
- Exporter logic: `floorist/src/floorist/floorist.py:1`
- Examples: `rhsm-subscriptions/swatch-tally/deploy/clowdapp.yaml:260`, `compliance-backend/deploy/clowdapp.yaml:704`, `patchman-engine/deploy/clowdapp.yaml:1079`
