import os
from datetime import date, datetime, timezone

from pymongo import ASCENDING, DESCENDING, MongoClient, ReplaceOne


MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "churn_db")

CUSTOMERS_COLLECTION = os.getenv("MONGO_COLLECTION_CUSTOMERS", "customers")
ANALYTICS_COLLECTION = os.getenv("MONGO_COLLECTION_CHURN_ANALYTICS", "churn_analytics")
WINDOWS_COLLECTION = os.getenv("MONGO_COLLECTION_WINDOW_ANALYTICS", "churn_time_windows")

CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/churn-checkpoints")
TRIGGER_INTERVAL = os.getenv("MONGO_TRIGGER_INTERVAL", "20 seconds")


_client = None


def get_database():
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10_000)
    return _client[MONGO_DB]


def init_database():
    db = get_database()
    db.command("ping")

    customers = db[CUSTOMERS_COLLECTION]
    customers.create_index([("churn_status", ASCENDING)])
    customers.create_index([("location", ASCENDING)])
    customers.create_index([("age_group", ASCENDING)])
    customers.create_index([("event_timestamp", DESCENDING)])

    analytics = db[ANALYTICS_COLLECTION]
    analytics.create_index([("dimension", ASCENDING), ("group_value", ASCENDING)])

    windows = db[WINDOWS_COLLECTION]
    windows.create_index([("window_type", ASCENDING), ("window_start", ASCENDING)])

    print(f"[mongo] connected to {MONGO_URI}, database '{MONGO_DB}'")
    return db


def _to_mongo_value(value):
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    return value


def _row_to_document(row):
    return {key: _to_mongo_value(value) for key, value in row.asDict().items()}


def _upsert(collection_name, documents):
    if not documents:
        return None
    operations = [
        ReplaceOne({"_id": doc["_id"]}, doc, upsert=True) for doc in documents
    ]
    return get_database()[collection_name].bulk_write(operations, ordered=False)


def _log(name, batch_id, result, count):
    if result is None:
        return
    print(
        f"[mongo] {name} batch {batch_id}: {count} docs "
        f"(new={result.upserted_count}, updated={result.modified_count}, "
        f"unchanged={result.matched_count - result.modified_count})"
    )


def write_customers(batch_df, batch_id):
    now = datetime.now(timezone.utc)
    documents = []
    for row in batch_df.collect():
        doc = _row_to_document(row)
        if not doc.get("customer_id"):
            continue
        doc["_id"] = doc["customer_id"]
        doc["saved_at"] = now
        documents.append(doc)

    _log(CUSTOMERS_COLLECTION, batch_id, _upsert(CUSTOMERS_COLLECTION, documents), len(documents))


def write_churn_analytics(batch_df, batch_id):
    now = datetime.now(timezone.utc)
    documents = []
    for row in batch_df.collect():
        doc = _row_to_document(row)
        doc["_id"] = f"{doc['dimension']}:{doc['group_value']}"
        doc["updated_at"] = now
        documents.append(doc)

    _log(ANALYTICS_COLLECTION, batch_id, _upsert(ANALYTICS_COLLECTION, documents), len(documents))


def make_window_writer(window_type):
    def write_windows(batch_df, batch_id):
        now = datetime.now(timezone.utc)
        documents = []
        for row in batch_df.collect():
            doc = _row_to_document(row)
            doc["window_type"] = window_type
            doc["_id"] = f"{window_type}:{doc['window_start'].isoformat()}"
            doc["updated_at"] = now
            documents.append(doc)

        _log(f"{WINDOWS_COLLECTION}/{window_type}", batch_id,
             _upsert(WINDOWS_COLLECTION, documents), len(documents))

    return write_windows


def _start(df, name, output_mode, writer):
    return (
        df.writeStream
        .outputMode(output_mode)
        .foreachBatch(writer)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{name}")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .queryName(name)
        .start()
    )


def start_mongo_sinks(processed_df, summary_df, window_dfs):
    init_database()

    queries = [
        _start(processed_df, "mongo_customers", "append", write_customers),
        _start(summary_df, "mongo_churn_analytics", "complete", write_churn_analytics),
    ]
    for window_type, window_df in window_dfs.items():
        queries.append(
            _start(window_df, f"mongo_windows_{window_type}", "update",
                   make_window_writer(window_type))
        )
    return queries
