# Floorist Replacement Spec — Go single-image operator+exporter

Date: 2026-12-05
Repos in workspace: `floorist-operator@bb9df38` `floorist@b4f0e9d` at `~/Projects/floorist-research/`
Prior doc: `INVESTIGATION.md` §1-10

## 1. Goal
Replace obsolete `ansible.sdk.operatorframework.io/v1` operator (`ose-ansible-rhel9-operator:v4.19.0`, `ansible-operator 1.21.0`) and Python exporter (`ubi9-minimal` + 55 Py deps: `pandas 3.1.1`/`pyarrow 26`/`awswrangler 3.18`) with one UBI Go image exposing 2 binaries (`operator` + `exporter`) using `ubi10/go-toolset:1.26 → ubi10/ubi-micro:10.3` (see `koku-service-operator/Dockerfile:3`).

## 2. Inventory — who uses Floorist today (from app-interface `sourcebot`)

`grep managedResourceTypes: FloorPlan` → 26 references, distinct services ≈ 15:

`advisor`, `compliance`, `vulnerability`, `host-inventory`, `patchman`, `playbook-dispatcher`, `image-builder`, `notifications`, `sources`, `rhsm-subscriptions` (4 sub-products: `swatch-billable-usage`, `swatch-contracts`, `swatch-tally`, `swatch-utilization` × 2 envs), `content-sources`, `cloud-connector`, `distributors`, `ansible-wisdom`, `malware-detection`, `pulp`, `export-service` (commented).

### Concrete FloorPlan examples (verified via `gh api` + local `patchman-issue` checkout)

- **rhsm-subscriptions/swatch-tally** (`rhsm-subscriptions/swatch-tally/deploy/clowdapp.yaml:floorplan_spec`): `YAML anchor &floorplan_spec_base` with `database.secretName=${FLOORIST_DB_SECRET_NAME}` `objectStore.secretName=${FLOORIST_BUCKET_SECRET_NAME}` `logLevel=${FLOORIST_LOGLEVEL}` `resources limits 400m/500Mi requests 200m/250Mi` `queries[]` 3 entries (`tally_snapshots`/`tally_measurements`/`subscriptions`) `chunksize 50000`, `FLOORIST_SUSPEND=${{FLOORIST_SUSPEND}}`, doubled as `swatch-tally` + `swatch-tally-test` (prod/preprod vs dev/sandbox with `egress-s3` / `snowpipe-s3-*`). Same pattern for `swatch-billable-usage`, `swatch-contracts`, `swatch-utilization`.
- **compliance-backend** (`deploy/clowdapp.yaml`): 3 FloorPlans `compliance` (`insights/compliance/policies`, `policy_hosts`, `failed_rules`) + `compliance-hms` (`hms_analytics/compliance/tests` chunksize 200000) + `compliance-assigned-hosts` (`assigned_systems`) etc. — 6 prefixes total, queries with `CAST os_major_version AS TEXT`, `COUNT(rule_results)` etc.
- **patchman-engine** (`~/Projects/patchman-issue/patchman-engine/deploy/clowdapp.yaml:1079`): 2 FloorPlans `patchman` (`insights/patch/advisories` chunksize `${{FLOORIST_CHUNKSIZE}}=1000000`) + `patchman-hms` (`hms_analytics/...` chunksize 100000). Params: `FLOORIST_CHUNKSIZE`, `FLOORIST_HMS_CHUNKSIZE`, `CPU_REQUEST/MEM`, `FLOORIST_DB_SECRET_NAME=patchman-db`.

All use `${{` templating (Clowder template param) for `suspend`, `chunksize`; all share `secretName` indirection (Clowder-generated `db.host`/`db.user`/etc. secrets see `floorist-operator/roles/floorplan/tasks/main.yml:81`).

## 3. Functionality to preserve (must-have)

### 3.1 CRD — `FloorPlan` `metrics.console.redhat.com/v1alpha1`
Source: `floorist-operator/config/crd/bases/metrics.console.redhat.com_floorplans.yaml:6`

- `spec.database.secretName: string required` (`yaml:40`)
- `spec.objectStore.secretName: string required` (`yaml:55`)
- `spec.queries[]: {prefix: string, query: string, chunksize?: int}` (`yaml:113`) — `chunksize` may be `0|1000|50000|1000000|200000`, `0→None` meaning single frame (`floorist.py:196`)
- `spec.resources?: ResourceRequirements` (`yaml:64`) defaults `50m/250Mi→100m/500Mi` (`defaults/main.yml:7`)
- `spec.suspend: bool default false` (`yaml:113`) → `CronJob.spec.suspend` (`main.yml:60`)
- `spec.logLevel: string default INFO` (`yaml:49`) → `LOGLEVEL` env (`main.yml:128`)
- `status.schedule: string` via `operator_sdk.util.k8s_status` (`main.yml:159`) — must keep (consumers query `status.schedule` for slot allocation).

### 3.2 Operator controller
Source: `floorist-operator/roles/floorplan/tasks/main.yml:1` (166 lines), `defaults/main.yml:1`

- **List-watch** `FloorPlan` cluster-wide (RBAC `floorplan_editor/viewer` `config/rbac/floorplan_*.yaml`).
- **Schedule allocator**: `used_slots = status.schedule → min hr` (`main.yml:18`), `available_slots = product(range(0,24), range(0,60,step))` where `step = schedule_step:5` (`defaults/main.yml:2`) minus `skip_schedules: ['0 0']` (`defaults/main.yml:3`), `schedule = existing_schedule else first(available - used) + ' * * *'` (`main.yml:38`). Must be deterministic sorted.
- **Reconcile**: `CreateOrUpdate ConfigMap {{name}}-floorplan` with `queries|to_nice_yaml` (`main.yml:4`) owned by FloorPlan.
- **CreateOrUpdate CronJob `floorist-{{name}}-exporter`** (`main.yml:45`) with `metadata.labels app/pod service:floorist`, `annotations ignore-check.kube-linter` (`main.yml:54`), `spec.concurrencyPolicy:Forbid failedJobsHistoryLimit:1 successfulJobsHistoryLimit:3 schedule:{{schedule}} suspend:{{suspend}}` (`main.yml:56`), `jobTemplate.spec.template.spec restartPolicy:Never terminationGracePeriodSeconds:30 automountServiceAccountToken:false` (`main.yml:72`), container `image: ${FLOORIST_IMAGE}:${FLOORIST_IMAGE_TAG}` (`main.yml:76`, from `config/manager/manager.yaml:28`), 8 envs `AWS_*`←`objectStore.secretName` + `POSTGRES_*`←`database.secretName` (`main.yml:81-125`), `FLOORPLAN_FILE=/tmp/floorplan/floorplan.yaml` (`main.yml:126`), `LOGLEVEL` (`main.yml:128`), `livenessProbe exec pgrep -f python` (replace with `/healthz` in Go), `ports 9000/metrics` (`main.yml:138`), `resources` (`main.yml:142`), `volumeMounts/volumes` ConfigMap (`main.yml:151`), `ownerReference` for GC.
- **Leader election** `--leader-elect --leader-election-id=floorist-operator --max-concurrent-reconciles=1` (`manager.yaml:25`), `resources limits 500m/768Mi requests 10m/256Mi` (`manager.yaml:52`).

### 3.3 Exporter
Source: `floorist/src/floorist/floorist.py:1` (304 lines), `config.py:1`, `floorplan.example.yaml:1`, `requirements.txt:1`

- Config via `isClowderEnabled()? LoadedConfig.database : POSTGRES_*` (`config.py:58`), `AWS_*`+`AWS_ENDPOINT` for minio (`config.py:35`→`wr.config.s3_endpoint_url` `floorist.py:75`), `FLOORPLAN_FILE` (`config.py:80`).
- Per-row `S3Client.make_path(prefix) → s3://{bucket}/{prefix}/year_created=%Y/month_created=%-m/day_created=%-d` (`floorist.py:96` Hive daily partition via `date.today()`).
- `DatabaseClient` `create_engine postgresql+psycopg2` `stream_results=True` (`floorist.py:130`), UUID OID 2950→STRING caster (`floorist.py:119`), `pd.read_sql(query, conn, chunksize=1000|None)` (`floorist.py:143`), `chunksize 0→None`.
- `wr.s3.to_parquet(data, target, index=False, compression="gzip", dataset=True, mode="append")` (`floorist.py:103`); empty → `put_object Body="" Key=path/` (`floorist.py:112`); `db.commit()` per dump (`floorist.py:220`).
- Retry `MAX_RETRIES=3 RETRY_DELAY=5` exp backoff `5*2^attempt` (`floorist.py:24`, `RetryPolicy:47`) only on `SerializationFailure|conflict with recovery|PendingRollbackError|invalid transaction` (`floorist.py:33`); before retry `s3.delete_objects(target)` (`floorist.py:212`); `rollback()` on `OperationalError` (`floorist.py:228`); `exit 1` if `dumped != total` (`floorist.py:292`).

## 4. Nice-to-have / tech debt to fix
- Replace `livenessProbe pgrep` with HTTP `/healthz` (operator already has `healthz:6789` `manager.yaml:32`).
- Expose real Prometheus metrics (port 8080/9000 currently stub).
- FIPS/must-gather, `arm64`, `ubi-micro` (see §6).

## 5. Open questions
- Keep dual image vs single image? Proposed single `ubi10/ubi-micro:10.3` with `/operator`+`/exporter` binaries (both `CGO_ENABLED=0` `tags=no_openssl` `GOFIPS140=v1.0.0` like `koku-service-operator/Dockerfile:12`).
- `chunksize` semantics preserved? Large `200000` workloads (compliance-hms) need streaming (`pgx` copy) not `pandas`.

## 6. Sourcebot verification (2026-12-05)

- **47 repos matched** `FloorPlan` via `sourcebot grep groupByRepo` — top: `rhsm-subscriptions 25/6 files`, `insights-host-inventory 43/9`, `compliance-backend 12/2`, `notifications-backend 8/1`, `patchman-engine 4/1`, `floorist-operator 32/14`.
- **rhsm-subscriptions** swatch family: `swatch-tally 9 prefixes` (tally_snapshots, measurements, subscriptions, ocp_cluster_data, pg_stat_user_tables, hosts, host_tally_buckets, instance_measurements, events), `swatch-contracts 8 prefixes`, `swatch-billable-usage 1 prefix billable_usage_remittance`, `swatch-utilization 1 prefix org_utilization_preference` — each doubled `name` + `name-test` (dev/sandbox vs prod/preprod), `chunksize 50000`, `resources 400m/500Mi`, via YAML anchor `&floorplan_spec_base` (`rhsm-subscriptions/swatch-tally/deploy/clowdapp.yaml:260`).
- **insights-host-inventory** (`deploy/clowdapp.yml:2309`): 2 FloorPlans `inventory` (`insights/inventory/hosts`) + `inventory-hms` with 11 `hms_analytics/inventory/${ENV_NAME}/hosts_metrics/*` prefixes (groups, hosts_count, daily_created_by_reporters, hosts_per_org_id, etc.) + commented `hosts` prefix.
- **notifications-backend** (`.rhcicd/floorist/floorplan.yaml:8`): 2 FloorPlans `notifications` (5 prefixes: email_subscriptions, integration_types, notification_deliveries, received_events, event_types_per_org) + `notifications-hms` (`hms_analytics/notifications/${FLOORIST_ENV_PREFIX}/notifications_deliveries`).
- **CI guard**: `rhsm-subscriptions/.github/workflows/ci.yml:170` validates each `FloorPlan.spec.queries.prefix` query via `yamlpath objects.(kind==FloorPlan).spec.queries.prefix`.

