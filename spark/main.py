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

SHOW_REJECTED = True


# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("CustomerChurnStreaming") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# 2. Get structured customer DataFrame (23 columns from Kafka)
customer_df = read_customer_stream(spark)


# 3. Apply validation -> transformation -> feature engineering
processed_df = process_customer_stream(customer_df)


# 4. Main output: valid, enriched customer records
#    Expected columns: 23 original + churn_flag, days_since_signup,
#    age_group, charge_category, support_category, usage_category,
#    purchase_category  (30 total)
processed_query = processed_df.writeStream \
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

    rejected_query = rejected_df.writeStream \
        .format("console") \
        .outputMode("append") \
        .option("truncate", "false") \
        .queryName("rejected_customers") \
        .start()

    rejected_query.awaitTermination()
else:
    processed_query.awaitTermination()