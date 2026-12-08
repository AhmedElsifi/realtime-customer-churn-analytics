# Database Integration — MongoDB

This module stores the processed customer records and the churn analytics
produced by Spark Structured Streaming in **MongoDB**, in real time.

```text
Kafka: customer_processed
        |
Spark Structured Streaming
  process_customer_stream ──────────────► customers
  churn_summary            ─────────────► churn_analytics
  windowed_stats (1 min / 1 day) ───────► churn_time_windows
        (foreachBatch + upsert)                 MongoDB: churn_db
```

## 1. Files

| File | Purpose |
|---|---|
| `spark/database/database_writer.py` | MongoDB connection, collection/index setup, `foreachBatch` writers, `start_mongo_sinks()` |
| `spark/main.py` (section 7) | Calls `start_mongo_sinks()` when `SAVE_TO_MONGO = True` |
| `docker-compose.yml` | `mongodb` (MongoDB 8.0) and `mongo-express` (web UI) services |
| `database/queries/churn_queries.js` | Retrieval / verification queries |

## 2. Database design

Database: **`churn_db`**

### `customers` — one document per customer

All 30 columns of the enriched Spark stream (23 original fields + `churn_flag`,
`days_since_signup`, `age_group`, `charge_category`, `support_category`,
`usage_category`, `purchase_category`) plus `saved_at`.

| Key | Value |
|---|---|
| `_id` | `customer_id` (e.g. `C1003`) |
| Dates | `signup_date`, `churn_date`, `event_timestamp` stored as BSON dates (UTC) |
| Indexes | `churn_status`, `location`, `age_group`, `event_timestamp` |

### `churn_analytics` — one document per (dimension, group)

Output of `churn_summary()`: 16 dimensions (overall, customer_status,
age_group, gender, location, income_level, monthly_charges, payment_method,
contract_type, calls, messages, data_usage, purchase_history,
purchase_frequency, support_calls, complaints).

| Key | Value |
|---|---|
| `_id` | `"<dimension>:<group_value>"` (e.g. `contract_type:Month-to-Month`) |
| Fields | `total_customers`, `churned_customers`, `active_customers`, `churn_rate_pct`, `avg_*`, `updated_at` |
| Index | `(dimension, group_value)` |

### `churn_time_windows` — one document per time window

Output of `windowed_stats()` for both windows defined in `churn_analytics.py`.

| Key | Value |
|---|---|
| `_id` | `"<window_type>:<window_start>"` |
| `window_type` | `support_calls` (1-minute windows) or `churn_trend` (1-day windows) |
| Fields | `window_start`, `window_end`, `total_support_calls`, `total_customers`, `churned_customers`, `active_customers`, `churn_rate_pct`, `updated_at` |
| Index | `(window_type, window_start)` |

## 3. How Spark writes to MongoDB

Each collection has its own streaming query using `foreachBatch`:

| Query | Source | Output mode | Collection |
|---|---|---|---|
| `mongo_customers` | `processed_df` | append | `customers` |
| `mongo_churn_analytics` | `churn_summary(processed_df)` | complete | `churn_analytics` |
| `mongo_windows_support_calls` | `windowed_stats(..., "1 minute")` | update | `churn_time_windows` |
| `mongo_windows_churn_trend` | `windowed_stats(..., "1 day")` | update | `churn_time_windows` |

For every micro-batch the writer collects the rows on the driver and sends
them to MongoDB in **one** `bulk_write` of `ReplaceOne(..., upsert=True)`
operations.

### No duplicate records

* Every document has a **deterministic `_id`** built from its natural key.
* Writes are **upserts**: a new key is inserted, an existing key is replaced.
* Each query has a **checkpoint** (`/tmp/churn-checkpoints/<query>`), so after
  a restart Spark continues from the last committed Kafka offset.

So retried batches, restarts, or a full replay of Kafka from `earliest`
update the existing documents instead of adding new ones.

## 4. Running

```powershell
docker compose up -d
```

Install the MongoDB driver in the Spark driver container (needed once after
the container is created; `foreachBatch` runs on the driver):

```powershell
docker exec -u root spark-master pip install pymongo==4.7.2
```

Submit the streaming job:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /opt/project/spark/main.py
```

Each batch is logged, for example:

```text
[mongo] customers batch 3: 100 docs (new=100, updated=0, unchanged=0)
[mongo] churn_analytics batch 3: 66 docs (new=0, updated=66, unchanged=0)
```

Configuration (environment variables, defaults shown):

| Variable | Default |
|---|---|
| `MONGO_URI` | `mongodb://mongodb:27017` |
| `MONGO_DB` | `churn_db` |
| `MONGO_COLLECTION_CUSTOMERS` | `customers` |
| `MONGO_COLLECTION_CHURN_ANALYTICS` | `churn_analytics` |
| `MONGO_COLLECTION_WINDOW_ANALYTICS` | `churn_time_windows` |
| `SPARK_CHECKPOINT_DIR` | `/tmp/churn-checkpoints` |
| `MONGO_TRIGGER_INTERVAL` | `20 seconds` |

To reprocess everything from Kafka, delete the checkpoints in both Spark
containers before submitting again (MongoDB documents are updated, not
duplicated):

```powershell
docker exec spark-master rm -rf /tmp/churn-checkpoints; docker exec spark-worker rm -rf /tmp/churn-checkpoints
```

## 5. Retrieving the data

* **Web UI:** http://localhost:8082 (mongo-express) → `churn_db`
* **MongoDB Compass / any client:** `mongodb://localhost:27017`
* **Verification queries:**

```powershell
docker exec mongodb mongosh churn_db --quiet --file /queries/churn_queries.js
```

The script prints collection sizes, checks that there are no duplicate
customers, shows churn rates by contract type and location, the daily churn
trend, and recomputes the contract-type churn rate directly from `customers`
to confirm it matches `churn_analytics`.

## 6. Test results (full dataset, 7,039 producer records)

| Check | Result |
|---|---|
| Records in `customer_processed` (after NiFi) | 3,886 |
| Rejected by Spark validation | 128 |
| Documents in `customers` | 3,758 |
| Distinct `customer_id` in `customers` | 3,758 (no duplicates) |
| `churn_analytics` overall `total_customers` | 3,758 (matches `customers`) |
| Churned customers (`churn_analytics` vs sum of `churn_flag`) | 637 = 637 |
| `churn_analytics` documents | 66 (16 dimensions) |
| Job restart with checkpoints | 0 new documents |
| Full replay without checkpoints | 3,758 updated, 0 new |
