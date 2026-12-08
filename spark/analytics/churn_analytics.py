
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    array, avg, coalesce, col, count, explode, lit, round, struct, sum,
    when, window,
)

WATERMARK_DELAY = "10 minutes"
SUPPORT_WINDOW = "1 minute"
TREND_WINDOW = "1 day"


def _band(column, low_max, medium_max):
    return (
        when(col(column).isNull(), "Unknown")
        .when(col(column) < low_max, "Low")
        .when(col(column) < medium_max, "Medium")
        .otherwise("High")
    )


def _dimensions():
    return {
        # Overall (one single group)
        "overall": lit("All customers"),
        # Active vs churned
        "customer_status": when(col("churn_flag") == 1, "Churned").otherwise("Active"),
        # Demographic
        "age_group": col("age_group"),
        "gender": col("gender"),
        "location": col("location"),
        "income_level": col("income_level"),
        # Billing (limits chosen from our dataset's value ranges)
        "monthly_charges": _band("monthly_charges", 200, 350),
        "payment_method": col("payment_method"),
        "contract_type": col("contract_type"),
        # Behavioral
        "calls": _band("calls_count", 100, 176),
        "messages": _band("messages_count", 170, 290),
        "data_usage": col("usage_category"),
        "purchase_history": col("purchase_category"),
        "purchase_frequency": _band("purchase_frequency", 0.17, 0.42),
        # Customer interaction
        "support_calls": col("support_category"),
        "complaints": _band("complaints_count", 1, 3),
    }


def _valid_status(df: DataFrame) -> DataFrame:
    return df.filter(col("churn_status").isin("Yes", "No"))


def _churn_metrics():
    return [
        count(lit(1)).alias("total_customers"),
        sum("churn_flag").alias("churned_customers"),
        sum(lit(1) - col("churn_flag")).alias("active_customers"),
        round(sum("churn_flag") * 100 / count(lit(1)), 2).alias("churn_rate_pct"),
    ]


def churn_summary(df: DataFrame) -> DataFrame:

    pairs = array(*[
        struct(
            lit(name).alias("dimension"),
            coalesce(expr.cast("string"), lit("Unknown")).alias("group_value"),
        )
        for name, expr in _dimensions().items()
    ])

    return (
        _valid_status(df)
        .withColumn("pair", explode(pairs))
        .groupBy(
            col("pair.dimension").alias("dimension"),
            col("pair.group_value").alias("group_value"),
        )
        .agg(
            *_churn_metrics(),
            round(avg("monthly_charges"), 2).alias("avg_monthly_charges"),
            round(avg("calls_count"), 2).alias("avg_calls"),
            round(avg("messages_count"), 2).alias("avg_messages"),
            round(avg("data_usage_gb"), 2).alias("avg_data_gb"),
            round(avg("purchases_count"), 2).alias("avg_purchases"),
            round(avg("customer_service_calls"), 2).alias("avg_support_calls"),
        )
        .orderBy("dimension", "group_value")
    )


def windowed_stats(df: DataFrame, window_duration: str) -> DataFrame:

    return (
        _valid_status(df)
        .filter(col("event_timestamp").isNotNull())
        .withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(window(col("event_timestamp"), window_duration))
        .agg(
            sum("customer_service_calls").alias("total_support_calls"),
            *_churn_metrics(),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "total_support_calls",
            "total_customers",
            "churned_customers",
            "active_customers",
            "churn_rate_pct",
        )
    )