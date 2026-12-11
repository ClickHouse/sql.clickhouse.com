# ClockBench nightly loader

This Cloud Run job recreates a ClickHouse `TimeSeries` table and loads the
ClockBench S dataset (30 days at a 15-second step) through Prometheus remote
write. The generated window ends five minutes before the job starts.

## Runtime configuration

The container reads:

- `HOST` (required): ClickHouse host without a scheme or port
- `PASS` (required): password for the `default` user
- `DB` (default `prometheus`)
- `TABLE` (default `metrics`)

ClockBench's generator, size definitions, and compiled load generator are
baked into the image. The running job does not access GitHub or require a
GitHub credential.

## Deploy

The deployment helper clones ClockBench using your local SSH access, copies
only the required build materials into the temporary build context, submits
Cloud Build, and removes the local copy:

```bash
PROJECT_ID=pmm-project-377716 bash load_scripts/clockbench/deploy.sh
```

Keep the resulting `gcr.io/PROJECT_ID/ch-clockbench` image private because it
contains source files from the private ClockBench repository. Set
`CLOCKBENCH_REF` to build a specific branch or tag instead of `main`.

Configure the runtime values after the first deployment. Injecting `PASS`
from Secret Manager still exposes it to the process as the requested
environment variable:

```bash
gcloud run jobs update ch-clockbench \
  --region us-central1 \
  --update-env-vars HOST=SERVICE_HOST,DB=prometheus,TABLE=metrics \
  --update-secrets PASS=CLICKHOUSE_PASSWORD_SECRET:latest
```

The job's runtime service account needs Secret Manager access to the
ClickHouse password secret.

The build also creates or updates
`ch-clockbench-scheduler-trigger`. It runs daily at 03:00 UTC by default. The
schedule can be overridden when submitting the build:

```bash
PROJECT_ID=pmm-project-377716 \
  bash load_scripts/clockbench/deploy.sh \
  --substitutions="_SCHEDULE=0 4 * * *,_TIME_ZONE=Etc/UTC"
```

The scheduler uses the project's default Compute Engine service account,
matching the other scheduled jobs in this project. That account needs the
Cloud Run Invoker role for `ch-clockbench`, and the Cloud Build service
account needs permission to manage Cloud Scheduler jobs.
