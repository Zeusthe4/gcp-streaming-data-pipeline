# GCP Streaming Data Pipeline (Pub/Sub to BigQuery)

![Google Cloud](https://img.shields.io/badge/Google%20Cloud-Pub%2FSub-4285F4?logo=googlecloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-Partitioned%20%26%20Clustered-4285F4?logo=googlecloud&logoColor=white)

A serverless streaming ingestion pipeline on Google Cloud. JSON events are published to **Pub/Sub**, and a **BigQuery subscription** writes them directly into a **partitioned and clustered** BigQuery table. Messages that cannot be written are routed to a **dead-letter topic**. Cost controls (partition expiration and a required partition filter) are built into the table design.

This project deploys into the `dev-workload` project created by my [gcp-landing-zone-terraform](https://github.com/<your-username>/gcp-landing-zone-terraform) repository, but is otherwise standalone.

---

## What this deploys

| Resource | Purpose |
|---|---|
| Pub/Sub topic `events` | Receives incoming JSON events |
| BigQuery subscription `events-bq-sub` | Writes messages directly into BigQuery with no workers to manage |
| Dead-letter topic `events-dead-letter` and subscription | Holds messages that fail after 5 delivery attempts so they can be inspected |
| BigQuery dataset `streaming_demo` | Container for the table and view |
| BigQuery table `events` | Partitioned by day, clustered by `event_type` and `user_id` |
| BigQuery view `event_summary_7d` | Daily summary by event type, with the partition filter built in |

## Architecture

```
Publisher script ──> Pub/Sub topic ──> BigQuery subscription ──> BigQuery table
 (Cloud Shell)                │         (no workers to manage)    partitioned by day
                              │                                   clustered by type, user
                              └──> dead-letter topic ──> inspection subscription
```

## Design decisions

- **BigQuery subscription instead of Dataflow.** Pub/Sub writes straight into the table, so there are no workers to size, patch, or pay for. Dataflow earns its cost when events need transformation, windowing, enrichment, or joins before landing. Plain ingestion does not, so the simpler service is the better architecture here.
- **Daily partitioning on `event_time`.** Queries read only the days they ask for, which reduces cost and improves speed.
- **Clustering on `event_type` and `user_id`.** These are the most common filter columns, so queries filtering on them scan less data within each partition.
- **30-day partition expiration.** Old partitions are deleted automatically, which caps storage cost without a cleanup job.
- **Required partition filter.** A query without a time filter is rejected, which prevents accidental full-table scans and surprise bills.
- **Strict schema with `REQUIRED` fields.** The subscription uses the table schema, so a message missing a required field fails instead of writing bad data.
- **Dead-letter topic with 5 attempts.** Failed messages are preserved for inspection instead of being retried forever or silently dropped.
- **`--drop-unknown-fields`.** Extra fields in a message do not cause failures, which keeps producers and the table loosely coupled.
- **Least-privilege access.** The Pub/Sub service agent receives write access on the one table, not on the whole project.
- **View with the filter included.** The summary view contains the partition filter, so anyone querying it is protected from full scans.
- **Everything scripted.** The whole pipeline is created and destroyed from the command line, so it is reproducible.

## Repository structure

```
.
├── README.md
├── .gitignore
├── schema/
│   └── events.json
├── scripts/
│   └── publish-events.sh
├── sql/
│   ├── event_summary_view.sql
│   └── example-queries.sql
└── docs/images/              # Screenshots
```

## Key files

### Table schema: `schema/events.json`

```json
[
  {"name": "event_id",   "type": "STRING",    "mode": "REQUIRED"},
  {"name": "event_type", "type": "STRING",    "mode": "REQUIRED"},
  {"name": "user_id",    "type": "STRING",    "mode": "REQUIRED"},
  {"name": "amount",     "type": "FLOAT",     "mode": "NULLABLE"},
  {"name": "event_time", "type": "TIMESTAMP", "mode": "REQUIRED"}
]
```

### Event publisher: `scripts/publish-events.sh`

Uses only `gcloud`, so there are no packages to install. `DAYS_BACK` shifts `event_time` into the past so several daily partitions can be created.

```bash
#!/usr/bin/env bash
# Usage: [DAYS_BACK=n] ./publish-events.sh [count] [delay_seconds]
set -euo pipefail

COUNT="${1:-30}"
DELAY="${2:-0.2}"
TOPIC="${TOPIC:-events}"
PROJECT="${DEV_PROJECT:-$(gcloud config get-value project)}"
DAYS_BACK="${DAYS_BACK:-0}"

TYPES=(page_view add_to_cart purchase refund)
USERS=(u-1001 u-1002 u-1003 u-1004 u-1005)

echo "Publishing $COUNT events to $TOPIC (event_time shifted back $DAYS_BACK days)"
for i in $(seq 1 "$COUNT"); do
  TYPE=${TYPES[$((RANDOM % ${#TYPES[@]}))]}
  USER_ID=${USERS[$((RANDOM % ${#USERS[@]}))]}
  if [[ "$TYPE" == "purchase" || "$TYPE" == "refund" ]]; then
    AMOUNT="$((RANDOM % 200)).$(printf '%02d' $((RANDOM % 100)))"
  else
    AMOUNT="0"
  fi
  EVENT_TIME=$(date -u -d "${DAYS_BACK} days ago" +%Y-%m-%dT%H:%M:%SZ)
  MSG=$(printf '{"event_id":"%s","event_type":"%s","user_id":"%s","amount":%s,"event_time":"%s"}' \
    "$(cat /proc/sys/kernel/random/uuid)" "$TYPE" "$USER_ID" "$AMOUNT" "$EVENT_TIME")
  gcloud pubsub topics publish "$TOPIC" --project="$PROJECT" --message="$MSG" >/dev/null
  echo "published: $TYPE $USER_ID $AMOUNT"
  sleep "$DELAY"
done
```

### Summary view: `sql/event_summary_view.sql`

```sql
CREATE OR REPLACE VIEW `__PROJECT__.__DATASET__.event_summary_7d` AS
SELECT
  DATE(event_time) AS event_date,
  event_type,
  COUNT(*) AS events,
  COUNT(DISTINCT user_id) AS unique_users,
  ROUND(SUM(amount), 2) AS total_amount
FROM `__PROJECT__.__DATASET__.events`
WHERE event_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY event_date, event_type;
```

### Example query: `sql/example-queries.sql`

```sql
-- Rows per day (the partition filter is required)
SELECT DATE(event_time) AS day, COUNT(*) AS row_count
FROM `__PROJECT__.__DATASET__.events`
WHERE event_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY day
ORDER BY day;
```

The `__PROJECT__` and `__DATASET__` placeholders are replaced at run time by a small `rsql` shell function, so no environment-specific values are committed.

## Prerequisites

- A Google Cloud project to deploy into (this one uses `dev-workload`)
- Cloud Shell access
- Permission to enable APIs, create Pub/Sub resources, and manage BigQuery datasets in the project

## Step-by-step deployment

### Step 1: Set and save variables

Cloud Shell sessions reset, so variables are saved to a file that can be restored with one command. Names are case-sensitive.

```bash
export REGION="us-east1"
export DATASET="streaming_demo"
export TOPIC="events"
export SUB="events-bq-sub"
export DLQ_TOPIC="events-dead-letter"
export DLQ_SUB="events-dead-letter-sub"
export ME=$(gcloud config get-value account)
export DEV_PROJECT=$(gcloud projects list --filter="name:dev-workload" --format="value(projectId)")
gcloud config set project $DEV_PROJECT
export PROJECT_NUMBER=$(gcloud projects describe $DEV_PROJECT --format="value(projectNumber)")
export PUBSUB_SA="service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com"

cat > ~/pipe-vars.sh << EOF
export REGION="$REGION"
export DATASET="$DATASET"
export TOPIC="$TOPIC"
export SUB="$SUB"
export DLQ_TOPIC="$DLQ_TOPIC"
export DLQ_SUB="$DLQ_SUB"
export ME="$ME"
export DEV_PROJECT="$DEV_PROJECT"
export PROJECT_NUMBER="$PROJECT_NUMBER"
export PUBSUB_SA="$PUBSUB_SA"
gcloud config set project $DEV_PROJECT >/dev/null 2>&1
EOF
```

If a variable ever prints blank, run `source ~/pipe-vars.sh`. The file is excluded from the repository.

### Step 2: Enable the APIs

```bash
gcloud services enable pubsub.googleapis.com bigquery.googleapis.com --project=$DEV_PROJECT
gcloud beta services identity create --service=pubsub.googleapis.com --project=$DEV_PROJECT
```

The second command creates the Pub/Sub service agent so it can be granted table access in Step 5.

### Step 3: Clone the repository and define the SQL helper

```bash
git clone https://github.com/<your-username>/gcp-streaming-data-pipeline.git
cd gcp-streaming-data-pipeline

rsql() { sed -e "s/__PROJECT__/$DEV_PROJECT/g" -e "s/__DATASET__/$DATASET/g" "$1"; }
```

### Step 4: Create the dataset and the partitioned, clustered table

```bash
bq --location=$REGION --project_id=$DEV_PROJECT mk --dataset \
  --description="Streaming demo dataset" ${DEV_PROJECT}:${DATASET}

bq --location=$REGION --project_id=$DEV_PROJECT mk --table \
  --time_partitioning_type=DAY \
  --time_partitioning_field=event_time \
  --time_partitioning_expiration=2592000 \
  --require_partition_filter=true \
  --clustering_fields=event_type,user_id \
  --description="Streamed events, partitioned by day and clustered by type and user" \
  ${DEV_PROJECT}:${DATASET}.events schema/events.json
```

| Setting | Why |
|---|---|
| Daily partitioning on `event_time` | Queries read only the days they ask for |
| Partition expiration, 2592000 seconds (30 days) | Caps storage cost automatically |
| Require partition filter | Queries without a time filter are rejected |
| Clustering on `event_type`, `user_id` | Filters on these columns scan less data within a partition |

Verify the configuration:

```bash
bq show --format=prettyjson ${DEV_PROJECT}:${DATASET}.events | grep -E -A3 '"timePartitioning"|"clustering"|"requirePartitionFilter"'
```

![Table details showing partitioning and clustering](https://github.com/user-attachments/assets/5df62b8e-c4b2-4e55-867c-bba9de7a27d3)


### Step 5: Create the topics and grant table access

```bash
gcloud pubsub topics create $TOPIC
gcloud pubsub topics create $DLQ_TOPIC
gcloud pubsub subscriptions create $DLQ_SUB --topic=$DLQ_TOPIC

bq add-iam-policy-binding \
  --member="serviceAccount:${PUBSUB_SA}" --role="roles/bigquery.dataEditor" \
  ${DEV_PROJECT}:${DATASET}.events

bq add-iam-policy-binding \
  --member="serviceAccount:${PUBSUB_SA}" --role="roles/bigquery.metadataViewer" \
  ${DEV_PROJECT}:${DATASET}.events
```

Access is scoped to the one table. If `bq add-iam-policy-binding` is not available in your version, grant the same two roles on the project instead, and treat that as a tradeoff to document.

### Step 6: Create the BigQuery subscription with dead-lettering

```bash
gcloud pubsub subscriptions create $SUB \
  --topic=$TOPIC \
  --bigquery-table=${DEV_PROJECT}:${DATASET}.events \
  --use-table-schema \
  --drop-unknown-fields \
  --dead-letter-topic=$DLQ_TOPIC \
  --max-delivery-attempts=5

gcloud pubsub topics add-iam-policy-binding $DLQ_TOPIC \
  --member="serviceAccount:${PUBSUB_SA}" --role="roles/pubsub.publisher"

gcloud pubsub subscriptions add-iam-policy-binding $SUB \
  --member="serviceAccount:${PUBSUB_SA}" --role="roles/pubsub.subscriber"
```

The subscription must exist before the second binding can be applied to it.

![Subscription configured with BigQuery delivery and a dead-letter topic](https://github.com/user-attachments/assets/d883a88a-3743-4529-85b4-b3fb6397775a)


### Step 7: Test with one message

```bash
chmod +x scripts/publish-events.sh
./scripts/publish-events.sh 1 0
sleep 30

bq query --use_legacy_sql=false --location=$REGION --project_id=$DEV_PROJECT \
  "SELECT * FROM \`${DEV_PROJECT}.${DATASET}.events\` WHERE event_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)"
```

One row should appear, which confirms the whole path works.

![First row landing in BigQuery](https://github.com/user-attachments/assets/7bfdf56d-9b56-4887-a4ea-44f3fef18f4e)


### Step 8: Load data across several days

```bash
./scripts/publish-events.sh 30 0.2
DAYS_BACK=1 ./scripts/publish-events.sh 20 0.2
DAYS_BACK=2 ./scripts/publish-events.sh 20 0.2
```

The backdated runs create three daily partitions. After about a minute:

```bash
bq query --use_legacy_sql=false --location=$REGION --project_id=$DEV_PROJECT \
  "$(rsql sql/example-queries.sql)"
```

Expected: three days with roughly 20, 20, and 31 rows (the extra row is the Step 7 test message).

### Step 9: Create the view and query it

```bash
rsql sql/event_summary_view.sql | bq query --use_legacy_sql=false \
  --location=$REGION --project_id=$DEV_PROJECT

bq query --use_legacy_sql=false --location=$REGION --project_id=$DEV_PROJECT \
  "SELECT * FROM \`${DEV_PROJECT}.${DATASET}.event_summary_7d\` ORDER BY event_date, event_type"
```

![Summary view results across three days](https://github.com/user-attachments/assets/e8cb3c9c-b6af-4f54-813d-0628a2824565)


### Step 10: Prove the cost controls work

A query without a partition filter is rejected:

```bash
bq query --use_legacy_sql=false --location=$REGION --project_id=$DEV_PROJECT \
  "SELECT COUNT(*) FROM \`${DEV_PROJECT}.${DATASET}.events\`"
```

Expected error: `Cannot query over table ... without a filter over column(s) 'event_time' that can be used for partition elimination`.

![Query rejected without a partition filter](https://github.com/user-attachments/assets/dbec1050-0565-484c-88d4-4559e70d14af)


A dry run with a filter reports how much data would be scanned without running the query:

```bash
bq query --dry_run --use_legacy_sql=false --location=$REGION --project_id=$DEV_PROJECT \
  "SELECT COUNT(*) FROM \`${DEV_PROJECT}.${DATASET}.events\` WHERE event_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY) AND event_type = 'purchase'"
```

### Step 11: Test the dead-letter path

Send a message that is not JSON and one that is missing required fields:

```bash
gcloud pubsub topics publish $TOPIC --message="this is not valid json"
gcloud pubsub topics publish $TOPIC --message='{"event_id":"bad-1","event_type":"purchase"}'
```

Pub/Sub retries each message up to 5 times before forwarding it, which takes a few minutes:

```bash
sleep 180
gcloud pubsub subscriptions pull $DLQ_SUB --limit=5 --auto-ack
```

Both failed messages appear with their original data. Pulling with `--auto-ack` removes them from the subscription.

![Dead-lettered messages pulled from the inspection subscription](https://github.com/user-attachments/assets/fd1337cb-4987-40a4-b0fb-7a28ad594ac9)


Confirm the bad data never reached the table:

```bash
bq query --use_legacy_sql=false --location=$REGION --project_id=$DEV_PROJECT \
  "SELECT COUNT(*) AS bad_rows FROM \`${DEV_PROJECT}.${DATASET}.events\` WHERE event_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY) AND event_id = 'bad-1'"
```

The result should be `0`, showing that schema enforcement worked.

## Troubleshooting

Common issues with this setup and how to resolve them. Edit this table to reflect what you actually hit.

| Problem | Cause | Fix |
|---|---|---|
| Variables print blank, or commands fail on an empty value | Cloud Shell session reset | Run `source ~/pipe-vars.sh` |
| `rsql: command not found` | The helper function is lost when the session resets | Redefine it as shown in Step 3 |
| Test message never reaches the table | Missing table permissions for the Pub/Sub service agent, or a schema or timestamp problem | Pull from the dead-letter subscription to read the failure, and recheck the Step 5 bindings |
| `Not found: Dataset` on queries | The dataset lives in `us-east1` and `bq` defaulted to another location | Add `--location=$REGION` |
| Rows appear late | BigQuery subscriptions can lag by a minute or two | Wait and rerun the query |
| Dead-letter pull returns nothing | Retries take a few minutes, or the messages were already pulled with `--auto-ack` | Wait and pull again |
| Query rejected with a partition filter error | The table requires a time filter, which is intended | Add `WHERE event_time >= ...` |

## Security notes

- No service account keys are created or stored.
- The Pub/Sub service agent has write access on a single table only.
- The table rejects malformed messages through `REQUIRED` schema fields, and failures are preserved in the dead-letter topic.
- `.gitignore` excludes key files, `.env` files, and the local variables file. It deliberately does not exclude `*.json`, because the table schema is JSON.
- Environment-specific values are injected at run time and are not committed.

## Cost

Pub/Sub and BigQuery both have free tiers that cover a few hundred test messages and small queries. The partition expiration and required partition filter limit storage growth and query cost if this table were ever scaled up. The teardown removes everything.

## Teardown

```bash
source ~/pipe-vars.sh

gcloud pubsub subscriptions delete $SUB --quiet
gcloud pubsub subscriptions delete $DLQ_SUB --quiet
gcloud pubsub topics delete $TOPIC --quiet
gcloud pubsub topics delete $DLQ_TOPIC --quiet

bq rm -r -f -d ${DEV_PROJECT}:${DATASET}
```

The last command removes the dataset, table, and view. Verify nothing remains:

```bash
gcloud pubsub topics list --format="value(name)"
gcloud pubsub subscriptions list --format="value(name)"
bq ls --project_id=$DEV_PROJECT --location=$REGION
```

If you granted the BigQuery roles at project level as a fallback, remove those bindings as well. The `dev-workload` project is managed by the landing zone Terraform and stays in place.



## License

Released under the [MIT License](LICENSE).
