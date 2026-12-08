import sys
from pathlib import Path

# Get project root automatically
PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from spark.ingestion.kafka_consumer import read_customer_stream
from spark.processing.data_processing import (
    process_customer_stream,
    validate_customers,
)
from spark.analytics.churn_analytics import (
    SUPPORT_WINDOW,
    TREND_WINDOW,
    churn_summary,
    windowed_stats,
)

SHOW_PROCESSED = False   # True to print every enriched record
SHOW_REJECTED = True
SAVE_TO_MONGO = True


# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("CustomerChurnStreaming") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# 2. Get structured customer DataFrame (23 columns from Kafka)
customer_df = read_customer_stream(spark)


# 3. Apply validation -> transformation -> feature engineering
processed_df = process_customer_stream(customer_df)


# 4. Optional: valid, enriched customer records (30 columns)
if SHOW_PROCESSED:
    processed_df.writeStream \
        .format("console") \
        .outputMode("append") \
        .option("truncate", "false") \
        .queryName("processed_customers") \
        .start()


# 5. Optional: rejected rows with rejection_reason (debug / report)
if SHOW_REJECTED:
    rejected_df = (
        validate_customers(customer_df)
        .filter(~col("is_valid"))
        .select(
            "customer_id",
            "rejection_reason",
        )
    )

    rejected_df.writeStream \
        .format("console") \
        .outputMode("append") \
        .option("truncate", "false") \
        .queryName("rejected_customers") \
        .start()


# 6. Churn analytics
def start_console_query(df, name, output_mode):
    return df.writeStream \
        .format("console") \
        .outputMode(output_mode) \
        .option("truncate", "false") \
        .option("numRows", 200) \
        .trigger(processingTime="20 seconds") \
        .queryName(name) \
        .start()


start_console_query(
    churn_summary(processed_df), "churn_summary", "complete")

start_console_query(
    windowed_stats(processed_df, SUPPORT_WINDOW),
    "support_calls_over_time", "update")

start_console_query(
    windowed_stats(processed_df, TREND_WINDOW),
    "churn_trend", "update")


if SAVE_TO_MONGO:
    from spark.database.database_writer import start_mongo_sinks

    start_mongo_sinks(
        processed_df=processed_df,
        summary_df=churn_summary(processed_df),
        window_dfs={
            "support_calls": windowed_stats(processed_df, SUPPORT_WINDOW),
            "churn_trend": windowed_stats(processed_df, TREND_WINDOW),
        },
    )


# 7. Keep the application running while any query is active
spark.streams.awaitAnyTermination()