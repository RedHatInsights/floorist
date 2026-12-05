# Floorist Detailed Functionality Spec & Coverage Matrix

Date: 2026-12-05  Branch: `feat/go-rewrite-plan` @ `martinpovolny/floorist`
Upstream: `floorist@b4f0e9d` `floorist-operator@bb9df38`
Sourcebot: 47 repos with `FloorPlan`, top verified via `gh api` (rhsm, hbi, compliance, notifications, patchman)

## A. Functional inventory (normative)

### A1. CRD `FloorPlan` `metrics.console.redhat.com/v1alpha1` — `floorist-operator/config/crd/bases/metrics.console.redhat.com_floorplans.yaml:6`
| # | Field | Type | Required | Default | Operator use | Exporter use | Example |
|---|-------|------|----------|---------|--------------|--------------|---------|
| F1 | `spec.database.secretName` | string | yes | — | `env POSTGRES_* ← secret.db.host/user/password/name` `main.yml:106` | `config.py:58` Clowder vs env | `${FLOORIST_DB_SECRET_NAME}`=swatch-stage-db-ro |
| F2 | `spec.objectStore.secretName` | string | yes | — | `env AWS_* ← secret.bucket/region/endpoint…` `main.yml:81` | `config.py:33` `wr.config.s3_endpoint_url` | `egress-s3` |
| F3 | `spec.queries[].prefix` | string | yes | — | ConfigMap `queries\|to_nice_yaml` `main.yml:12` | `S3Client.make_path(prefix)` `floorist.py:96` → `s3://bucket/prefix/year_created=%Y/...` | `insights/compliance/policies` |
| F4 | `spec.queries[].query` | string | yes | — | same | `pd.read_sql(query)` `floorist.py:143` | `SELECT DISTINCT … FROM policies` |
| F5 | `spec.queries[].chunksize` | int | no | 1000 | pass-through | `row.get(chunksize,1000) or None` `floorist.py:196` (`0→None` single frame) | 50000,200000,1000000 |
| F6 | `spec.resources` | ResourceRequirements | no | `50m/250Mi→100m/500Mi` `defaults/main.yml:7` | `CronJob container.resources` `main.yml:142` | — | `400m/500Mi` (rhsm) |
| F7 | `spec.suspend` | bool | no | false | `CronJob.spec.suspend` `main.yml:60` | — | `${{FLOORIST_SUSPEND}}` |
| F8 | `spec.logLevel` | string | no | INFO | `env LOGLEVEL` `main.yml:128` | `logging.basicConfig LOGLEVEL` `floorist.py:297` | DEBUG |
| F9 | `status.schedule` | string | — | — | `k8s_status schedule` `main.yml:159` written, used for slot dedup | — | `5 3 * * *` |

### A2. Operator controller — `floorist-operator/roles/floorplan/tasks/main.yml:1` (166 lines) + `defaults/main.yml:1` + `config/manager/manager.yaml:1`
| # | Behaviour | Spec line | Test | Notes |
|---|-----------|-----------|------|-------|
| O1 | Watch `FloorPlan` cluster-wide, RBAC `floorplan_editor/viewer` | `config/rbac/floorplan_*.yaml` | molecule `floorplan_test.yml:1` (creates CR, waits `Successful`) | Must keep leader election `floorist-operator` `max-concurrent-reconciles=1` `manager.yaml:25` |
| O2 | Schedule allocator: `used_slots = status.schedule→“min hr”` `main.yml:18`, `available_slots=product(0..24,0..60,step) step=5 skip 0 0` `main.yml:28`, `schedule=existing else first(available-used)+“ * * *”` `main.yml:38` | `defaults/main.yml:2-3` | ❌ NOT TESTED (molecule has `assert: that: false` FIXME) | Critical for 15 services → thundering herd if broken |
| O3 | CreateOrUpdate `ConfigMap {{name}}-floorplan` with `queries` | `main.yml:4` | ❌ not tested | GC via ownerRef |
| O4 | CreateOrUpdate `CronJob floorist-{{name}}-exporter` with labels `service:floorist`, annotation `ignore-check.kube-linter`, `concurrencyPolicy Forbid failedJobs=1 success=3` `main.yml:45` | ❌ | — |
| O5 | `CronJob` pod spec: `restartPolicy Never terminationGrace 30 automountSA false` `main.yml:72`, 8 secret envs `main.yml:81`, `FLOORPLAN_FILE=/tmp/floorplan/floorplan.yaml` `main.yml:126`, `LOGLEVEL` `main.yml:128`, `livenessProbe pgrep python` `main.yml:130` (replace), `ports 9000/metrics` `main.yml:138`, `volume mounts` `main.yml:151` | `floorist-operator/config/crd/bases` | ❌ | — |
| O6 | `FLOORIST_IMAGE`+`TAG` from manager env `manager.yaml:28` → CronJob image `main.yml:76` | — | — | Single-image proposal collapses to one repo |
| O7 | Resources `requests 10m/256Mi limits 500m/768Mi` `manager.yaml:52` | — | — | — |

### A3. Exporter — `floorist/src/floorist/floorist.py:1` (304 lines) + `config.py:1` + `requirements.txt:55`
| # | Behaviour | Line | Test | Notes |
|---|-----------|------|------|-------|
| E1 | Config `isClowderEnabled()?LoadedConfig.database:POSTGRES_*` `config.py:58` + `AWS_*` + `FLOORPLAN_FILE` `config.py:80` validation `isfile/R_OK` `config.py:87` | `config.py:58` | `test_floorist.py:48` `test_unset_s3_credentials`, `test_invalid_pg_credentials`, `test_missing_floorplan` | Clowder path untested in standalone |
| E2 | DB `create_engine postgresql+psycopg2 stream_results=True` `floorist.py:130` UUID OID2950→STRING `floorist.py:119` | — | `test_floorist.py:160` large_result | — |
| E3 | `pd.read_sql(query,chunksize=1000|None)` `floorist.py:143` `0→None` | — | `test_floorplan_with_custom_chunksize`, `test_zero_chunksize`, `test_large_result` | chunksize 200k/1M used in prod |
| E4 | S3 `make_path(prefix) → …/year_created=%Y/month_created=%-m/day_created=%-d` `floorist.py:96` `wr.s3.to_parquet gzip dataset append` `floorist.py:103` `put_object` empty `floorist.py:112` | — | `test_floorplan_with_empty_dataset`, `test_valid`, `test_multiple_dumps` | Real S3/minio tests (`docker-compose.yml`) |
| E5 | Retry `MAX_RETRIES=3 RETRY_DELAY 5 exp 5*2^attempt` `floorist.py:24` only `SerializationFailure|conflict with recovery|PendingRollbackError|invalid transaction` `floorist.py:33` + `s3.delete_objects` before retry `floorist.py:212` + `rollback()` `floorist.py:228` → `exit 1` if dumped!=total `floorist.py:292` | `test_floorist_standalone.py:15` `TestIsRetryableDbError` (8 tests), `TestS3CleanupFailure`, `TestRetryIntegration` (4 tests), `TestS3BucketFallback` (3), `TestTransactionIsolation`, `TestWriteParquetEmptyResult` (3) | Standalone mocked, good coverage |
| E6 | Prefix validation (minio `XMinioInvalidObjectName`) | — | `test_floorplan_with_invalid_prefix` | — |

## B. Usage inventory (how projects actually use Floorist)

| Service | FloorPlans | Prefixes (sample) | chunksize | resources | suspend | Notes |
|---------|------------|-------------------|-----------|-----------|---------|-------|
| rhsm-subscriptions/swatch-tally | 2 (tally + tally-test) | 9: tally_snapshots, tally_measurements, subscriptions, ocp_cluster_data, pg_stat_user_tables, hosts, host_tally_buckets, instance_measurements, events | 50000 | 400m/500Mi | `${{FLOORIST_SUSPEND}}` false | Anchor `&floorplan_spec_base` `swatch-tally/deploy/clowdapp.yaml:260`, CI `ci.yml:170` yamlpath check |
| rhsm-swarch-contracts | 2 | 8: subscription, subscription_measurements, offering, sku_oid, sku_product_tag, sku_child_sku, contracts, contract_metrics | 50000 | same | same | `swatch-contracts/deploy/clowdapp.yaml:200` |
| rhsm-billable-usage | 2 | 1: billable_usage_remittance | 50000 | same | same | `swatch-billable-usage/deploy/clowdapp.yaml:162` |
| rhsm-utilization | 2 | 1: org_utilization_preference | 50000 | same | same | `swatch-utilization/deploy/clowdapp.yaml:134` |
| compliance-backend | 4 | 6: policies, policy_hosts, failed_rules, tests, assigned_systems, systems | 200000 (hms) | — | `${{FLOORIST_SUSPEND}}` | `deploy/clowdapp.yaml:704` |
| insights-host-inventory | 2 | 12: hosts (50000) + hms groups, hosts_count, daily_created_by_reporters, hosts_metrics/*, groups_metrics/* (10000) | 50000/10000 | — | — | `deploy/clowdapp.yml:2309` commented hosts |
| notifications-backend | 2 | 6: email_subscriptions, integration_types, notification_deliveries, received_events, event_types_per_org, notifications_deliveries (hms) | — | — | — | `.rhcicd/floorist/floorplan.yaml:8` |
| vulnerability-engine | 1 | 1: cve_business_risks | — | — | — | `deploy/clowdapp.yaml:897` |
| patchman-engine | 2 | 2: advisories (1000000), hms system-template-grouped (100000) | 1M/100k | 250m | `${{FLOORIST_SUSPEND}}` true perf | `deploy/clowdapp.yaml:1079` |
| advisor | 1 | — | — | — | false | `app-interface advisor/deploy.yml` FLOORIST_BUCKET |
| others | ~5 | — | — | — | — | distributor, image-builder, etc. `managedResourceTypes: FloorPlan` 26 refs |

All share `${{` template params for suspend/chunksize, double env (dev/sandbox vs prod/preprod), `secretName` indirection.

## C. Coverage matrix (spec ↔ tests ↔ usage)

| Spec | Spec line | Test | Usage hits | Gap |
|------|-----------|------|------------|-----|
| F1,F2 secretName | `main.yml:81` | ❌ no operator test, exporter `test_invalid_pg_credentials` | all 47 repos | Operator secret wiring untested — needs envtest |
| F3,F4 prefix+query | `main.yml:12` `floorist.py:143` | exporter `test_floorplan_without_query/prefix` `test_invalid_query` `test_multiple_dumps` | rhsm 9 prefixes, hbi 12 prefixes (complex JOINs, CAST, COUNT, CONCAT_WS) | No SQL syntax validation test for real tenant queries (ci.yml yamlpath only) |
| F5 chunksize 0/50k/200k/1M | `floorist.py:196` | `test_custom_chunksize` `test_zero_chunksize` `test_large_result` (1000→77 objects) | compliance 200k, patchman 1M, rhsm 50k | ✅ covered |
| F6 resources | `defaults:7` | ❌ | rhsm 400m/500Mi, hbi default | Operator default not asserted |
| F7 suspend | `main.yml:60` | ❌ (operator FIXME) `test_*suspend` only patchman ClowdJobs | All use `${{FLOORIST_SUSPEND}}` | Not tested |
| F8 logLevel | `main.yml:128` | ❌ | DEBUG (rhsm, compliance) | — |
| F9 status.schedule | `main.yml:159` | ❌ | allocator depends on it | Critical gap — O2 untested |
| O2 allocator | `main.yml:18,38` | ❌ `assert: false` | 15 services share schedule space `0..24*60/5=288 slots` | **HIGH RISK** — must add unit test before Go port |
| E4 Hive partition | `floorist.py:96` | `test_empty_dataset` `test_valid` | All prefixes `insights/…` `hms_analytics/…` | ✅ |
| E5 retry | `floorist.py:24,33` | `standalone.py:15` 8+4+3 tests | Prod sees SerializationFailure daily | ✅ best covered |
| E6 empty result | `floorist.py:112` | `test_empty_export_splits_bucket_with_embedded_prefix` | — | ✅ |

## D. Recommendations
1. Add operator allocator unit test (Go `envtest` or Python `test_floorplan_tasks.py`) before rewrite — capture `used_slots` dedup, `skip 0 0`, determinism.
2. Add `suspend` e2e (molecule `floorplan_test.yml` currently FIXME).
3. Go port keeps F5 large chunksize streaming via `pgx` (avoid pandas OOM on 1M rows).
4. CI: keep `rhsm ci.yml:170` yamlpath check for new Go CRD.


## E. Migration — drop-in replacement (same CRD, no Python)

- Keep `apiVersion: metrics.console.redhat.com/v1alpha1`, `kind: FloorPlan`, `metadata.name` cluster-wide, `spec` fields F1-F8 verbatim, `status.schedule` written identically (`main.yml:159`).
- CRD `floorplans.metrics.console.redhat.com` stays `served:true storage:true` no version bump — existing FloorPlans in `rhsm/*`, `compliance`, `hbi`, `notifications` require zero YAML change.
- Operator image swap only: `data/services/insights/floorist/deploy.yml` `quay.io/.../floorist-operator` → `quay.io/.../floorist-go` (same `resourceTemplates` `path: /deploy_template.yaml` → new repo template, `config/manager/manager.yaml:28` `FLOORIST_IMAGE` now points to same image `/exporter`).
- Image is UBI micro ~30 MB `ubi9/go-toolset:1.26 → ubi9/ubi-micro:9.8` no `ubi9-minimal` Python layer, no `requirements.txt` `pandas/pyarrow`, no `requirements.yml` ansible collections — pure `CGO_ENABLED=0` `GOFIPS140=v1.0.0`.
- Exporter binary reuses same `secretName`→8 envs contract `main.yml:81`, same `ConfigMap {{name}}-floorplan` name `main.yml:9`, same `CronJob floorist-{{name}}-exporter` naming `main.yml:47` — downstreams `s3://bucket/prefix/year_created=%Y/...` `floorist.py:96` unchanged so `dataverse`/`athena` consumers see identical partitions.
- Rollout: `oc apply -f bundle/manifests` with `served` CRD, `Deployment` rolling update, molecule `assert: true` smoke, one `FloorPlan` canary compare parquet row counts.


## F. Wiring — drop-in deployment (same CRD, same app-interface contract)

- **CRD**: `floorplans.metrics.console.redhat.com` `apiVersion apiextensions.k8s.io/v1` `scope Namespaced` `group metrics.console.redhat.com` `kind FloorPlan` `v1alpha1` `served:true storage:true` — identical YAML `config/crd/bases/metrics.console.redhat.com_floorplans.yaml:1` → no `conversion` needed.
- **Kustomize**: `config/crd/kustomization.yaml` + `config/rbac/role.yaml` (`floorplan_editor`/`viewer` `verbs create/get/list/patch/update/watch` on `floorplans`, `configmaps`, `cronjobs`, `events`), `config/rbac/role_binding.yaml`, `config/manager/manager.yaml` single `Deployment controller-manager` `replicas:1` `leaderElection floorist-operator` `max-concurrent-reconciles=1` `resources 500m/768Mi→10m/256Mi` `image quay.io/redhat-services-prod/insights-management-tenant/insights-floorist/floorist-go:latest` `args --leader-elect`, `ServiceAccount controller-manager`, `Service metrics` `port 8080`, `ServiceMonitor` `floorist-operator-system/floorist-operator.servicemonitor.yml` (app-interface `insights-stage`).
- **Single UBI image**: `Dockerfile` `FROM registry.access.redhat.com/ubi9/go-toolset:1.26 AS builder` → `FROM ubi9/ubi-micro:9.8` ships `/operator`+`/exporter` (`CGO_ENABLED=0 GOFIPS140=v1.0.0 GOTOOLCHAIN=local tags=no_openssl` — see `koku-service-operator/Dockerfile:12`). `Deployment` runs `/operator`, `CronJob` runs `/exporter` (same image `FLOORIST_IMAGE` env `manager.yaml:28` → `main.yml:76`).
- **Bundle/OLM**: `make bundle` `operator-sdk generate kustomize manifests` → `bundle/manifests` `bundle.Dockerfile` (if needed for `crcp01ue1` StageOps), else plain `deploy_template.yaml` like today `data/services/insights/floorist/deploy.yml:52` `path: /deploy_template.yaml` `url: https://github.com/RedHatInsights/floorist-operator` → swap to `martinpovolny/floorist` during dev, then `RedHatInsights/floorist` fork.
- **app-interface**: only image swap `quay.io/redhat-services-prod/.../floorist-operator` → `.../floorist-go` `imagePatterns` `data/services/insights/floorist/deploy.yml:46`, `resourceTemplates` targets `crcd/crcs02ue1/crcp01ue1` `floorist-operator-system` unchanged, `managedResourceTypes` already includes `FloorPlan`, `ServiceMonitor.monitoring.rhobs` etc.
- **Codespaces test wiring**: `.devcontainer/devcontainer.json` + `setup.sh` `k3d floorist-dev` `--disable=traefik` (from `cost_ai_grid_poc`), `KUBEBUILDER_ASSETS envtest`, `make test` (unit+envtest `cover.out` `coverage-gate`), `make run` `WATCH_NAMESPACE=...`, `kustomize build config/default | kubectl apply -f -` + `kubectl apply -f config/samples/metrics_v1alpha1_floorplan.yaml`, `k9s`/`kubectl` forward `9443`/`8000`.

