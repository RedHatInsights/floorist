# Floorist

Floorist dumps SQL queries from a PostgreSQL database into parquet files in an S3 bucket. It runs
on Kubernetes/OpenShift as an operator: a `FloorPlan` custom resource describes where to read, what
to export and where to write, and the operator keeps a CronJob that runs the exporter on the
schedule allocated to that FloorPlan.

Both binaries ship in one image:

* `/manager` — the operator (`ENTRYPOINT`, what the Deployment runs).
* `/exporter` — one dump run (`command: ["/exporter"]`, what the CronJob runs).

## Building and testing

```bash
make build            # bin/manager and bin/exporter
make test             # unit and envtest tests; needs KUBEBUILDER_ASSETS (make envtest)
make lint             # golangci-lint at the pinned version
make manifests generate verify-generated
make docker-build IMG=floorist:dev
make test-e2e IMG=floorist:dev   # needs a kind cluster: make kind-create
```

`make test-integration` runs the opt-in S3 test against a real object store (localstack on
`:4566` by default, override with `FLOORIST_S3_ENDPOINT`). `make verify-fips` asserts that the
image was built against the frozen FIPS 140-3 module (`v1.0.0`); whether a pod then runs in
FIPS mode is decided by the node it lands on, and both facts are logged at exporter startup.

## Deploying

```bash
make deploy IMG=quay.io/your-repo/floorist:tag
kubectl apply -f config/samples/metrics_v1alpha1_floorplan.yaml
kubectl -n floorist-system get floorplan floorplan-sample -o yaml   # status.schedule, Ready
```

CI (`.github/workflows/ci.yml`) only lints, tests and builds. Images are published by Konflux
(`.tekton/floorist-push.yaml`); nothing pushes to a registry from GitHub Actions.

## The `FloorPlan` resource

```yaml
apiVersion: metrics.console.redhat.com/v1alpha1
kind: FloorPlan
metadata:
  name: floorplan-sample
spec:
  database:                  # Secret with db.host, db.user, db.password, db.name
    secretName: floorplan-sample-db
  objectStore:               # Secret with bucket, aws_region, endpoint, aws_access_key_id,
    secretName: floorplan-sample-store  # aws_secret_access_key
  queries:
    - prefix: insights/example/table
      query: |
        SELECT org_id, id, name, created_at
        FROM public.example
        WHERE org_id IS NOT NULL
      chunksize: 100000      # rows per parquet object, 0 for one object, unset for 1000
  resources:                 # merged per key over the defaults (50m/250Mi, 100m/500Mi)
    limits:
      memory: 1Gi
  suspend: false
  logLevel: INFO
```

The operator creates the ConfigMap the Job mounts and the CronJob that mounts it, sets the
owner references so both are collected with the FloorPlan, reports the allocated cron schedule in
`status.schedule` and raises a `Ready` condition (with a `Warning` event when the spec is invalid).

## The exporter

The exporter reads the same `- prefix / query / chunksize` YAML list the Python exporter read
(`floorplan.example.yaml` is a standalone example), from the file named by `FLOORPLAN_FILE`, and
writes `<prefix>/year_created=<Y>/month_created=<M>/day_created=<D>/<uuid hex>.gz.parquet`.
`chunksize` rows per object; `0` streams the whole result into a single object.

Environment variables:

* `POSTGRES_SERVICE_HOST`, `POSTGRESQL_USER`, `POSTGRESQL_PASSWORD`, `POSTGRESQL_DATABASE`,
  `PGSSLMODE`; in a Clowder deployment `ACG_CONFIG` overrides these from the app-common
  configuration
* `AWS_BUCKET`, `AWS_REGION`, `AWS_ENDPOINT` (optional, for MinIO and other S3-compatible stores),
  `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (optional: the default credential chain is used
  when they are not set)
* `FLOORPLAN_FILE` — path to the floorplan YAML
* `LOGLEVEL` — `DEBUG`, `INFO`, `WARNING`, `ERROR`

Column types are mapped per PostgreSQL OID: integers widen to `int64`, floating point and `numeric`
become `double`, `date` is stored as a `DATE`, timestamps as `TIMESTAMP_MILLIS`, `bytea` stays
binary, and everything without a native parquet equivalent (JSON, arrays, UUID, …) is written as
UTF-8 JSON or text. Column names are preserved verbatim.

## Python exporter

The previous Python exporter is kept in `src/` and its test suite in `tests/` as the parity
reference; `docs/spec/` records the mapping between the two. It is no longer built, deployed or
run in CI.

The suite needs a PostgreSQL and an object store, and it takes them from the same template
Konflux's integration test deploys — `tests/templates/openshift-template.yaml` (PostgreSQL,
MinIO, and the `floorist` bucket). Every object in it is a core Kubernetes object, so it applies
to kind, k3d or a cluster, and `oc` is only used for client-side template rendering:

    make kind-create          # once, if there is no cluster yet
    make test-stack-up        # deploy PostgreSQL + MinIO, wait for the bucket
    make test-stack-forward   # forward 5432 and 9000 to localhost; Ctrl-C when done

    cp tests/env.yaml.example tests/env.yaml
    python3 -m venv .venv && . .venv/bin/activate
    pip install -e '.[test]'
    pytest tests

    make test-stack-down

## License

The application is available as open source under the terms of the
[Apache License, version 2.0](https://opensource.org/licenses/Apache-2.0).
