# GEE COG Stats

If you have created a COG back GEE asset, and requested statistics, this project helps you download them.

## Requirements

- `uv`
- Python 3.9 or newer
- Google Cloud CLI tools for local authentication and deployment
- Access to `gs://earthengine-stats/providers/<publisher_id>/`

## GCP services used

| Service | Purpose | Managed by | Cost label |
|---|---|---|---|
| Cloud Storage | Reads source stats files from `gs://earthengine-stats/` | Owned by Google | N/A |
| BigQuery | Stores the combined stats table and incremental state | `download.py` | Dataset and all jobs labeled `app=gee-cog-stats` |
| Cloud Run Jobs | Executes the download script on a schedule | `deploy-cloudrun.sh` | Labeled `app=gee-cog-stats` |
| Cloud Scheduler | Triggers the Cloud Run Job daily | `deploy-cloudrun.sh` | Not supported — no label API |
| Artifact Registry | Stores the Docker image | `deploy-cloudrun.sh` | Labeled `app=gee-cog-stats` |
| Cloud Build | Builds and pushes the Docker image | `deploy-cloudrun.sh` | Not supported — no label API |
| IAM | Service account with scoped roles for the above | `deploy-cloudrun.sh` | No cost |

## Usage

Run the download script from the repository root with one or more publisher IDs:

```sh
uv run download.py <publisher_id> [<publisher_id> ...]
```

For example:

```sh
uv run download.py landandcarbon
uv run download.py landandcarbon global-pasture-watch
```

Because `download.py` includes a uv shebang, you can also run it directly:

```sh
./download.py <publisher_id> [<publisher_id> ...]
```

Each publisher is processed in turn. If one publisher fails, the remaining publishers are still processed and the script exits non-zero at the end.

The script will:

1. Check that you are logged in to Google Cloud.
2. Read `gs://earthengine-stats/providers/<publisher_id>/index.txt` and save a copy to `data/<publisher_id>/index.txt`.
3. Stream each listed `earthengine_stats*` file from GCS into `data/<publisher_id>-combined.csv`.
4. Sort the combined CSV and expand the `Dataset` and `Interval` columns into more specific fields.

If you are not already logged in, the script runs:

```sh
gcloud auth login
```

The script rebuilds the combined CSV from the current GCS index on each run, so it is safe to rerun for the same publisher ID.

## Pushing to BigQuery

Pass `--bigquery PROJECT.DATASET.TABLE` to load the combined CSV into a BigQuery table after processing. The dataset and table are created automatically if they do not already exist. Every row is stamped with its `publisher_id`, and rows are merged on `(publisher_id, Start, End, Dataset)` — so multiple publishers can share one table and re-running only updates that publisher's rows.

```sh
uv run download.py landandcarbon --bigquery landandcarbon.gee_cog_stats.30_day_active_users
uv run download.py landandcarbon global-pasture-watch --bigquery landandcarbon.gee_cog_stats.test_30_day_active_users
```

The BigQuery client uses your active `gcloud` credentials, so no additional authentication is required beyond the login step.

## Incremental BigQuery ingestion

Pass `--incremental --bigquery PROJECT.DATASET.TABLE` to ingest only new files from the publisher index into BigQuery:

```sh
uv run download.py landandcarbon \
  --incremental \
  --bigquery landandcarbon.gee_cog_stats.30_day_active_users
```

Incremental mode uses two metadata tables next to the target table:

- `<table>__index_state` stores the last seen GCS generation for `index.txt`.
- `<table>__processed_files` tracks source files that have already been loaded.

The metadata tables are keyed by `publisher_id`, so a single table tracks state independently for every publisher.

If the index generation has not changed, the script exits without downloading or parsing the index. On the first incremental run for a publisher, the script loads the full index and records all indexed files as processed (merging into the target rather than overwriting it, so other publishers' rows are preserved). Later runs load only newly indexed files and merge rows by `(publisher_id, Start, End, Dataset)`.

## Running on a schedule

`deploy-cloudrun.sh` builds a Docker image, creates a Cloud Run Job, and sets up a Cloud Scheduler trigger. Scheduled runs use incremental BigQuery ingestion, so `BIGQUERY_TABLE` is required. Run it once to deploy; re-run to update the image or schedule.

```sh
GCP_PROJECT=<your-gcp-project> \
PUBLISHERS="<publisher-id> [<publisher-id> ...]" \
BIGQUERY_TABLE=<your-gcp-project>.<dataset>.<table> \
./deploy-cloudrun.sh
```

A single Cloud Run Job ingests every listed publisher into `BIGQUERY_TABLE` on each run. `PUBLISHERS` accepts a space- or comma-separated list (and `PUBLISHER_ID` is still accepted for a single publisher). For example, to deploy for Land & Carbon and Global Pasture Watch:

```sh
GCP_PROJECT=landandcarbon \
PUBLISHERS="landandcarbon global-pasture-watch" \
BIGQUERY_TABLE=landandcarbon.gee_cog_stats.30_day_active_users \
./deploy-cloudrun.sh
```

The script creates all required GCP resources (Artifact Registry repo, service account, IAM bindings, Cloud Run Job, Cloud Scheduler job). To run the job immediately after deploying:

```sh
gcloud run jobs execute gee-cog-stats --region us-central1 --project landandcarbon
```

Set `REGION` or `SCHEDULE` environment variables to override the defaults (`us-central1` and `0 6 * * *`). Re-running the deploy script with a different `PUBLISHERS` list updates the same job in place — add or remove publishers there rather than creating separate jobs.


## Cost monitoring

All GCP resources created by this pipeline are labeled `app=gee-cog-stats`. To see pipeline costs in the GCP Console:

1. Go to **Billing → Reports**
2. Under **Labels**, add a filter: key `app`, value `gee-cog-stats`

This breaks down costs by service for just this pipeline.

