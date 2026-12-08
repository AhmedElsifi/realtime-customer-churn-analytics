
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    count,
    lit,
    sum,
    when,
    round,
    window,
)


# Analytics configuration
WINDOW_DURATION = "1 hour"
WATERMARK_DELAY = "10 minutes"


def calculate_churn_metrics(
    df: DataFrame,
    group_columns: list = None,
) -> DataFrame:
    """
    Calculate total, active, and churned customer records
    and the churn rate within each time window.
    """

    if group_columns is None:
        group_columns = []

    grouping = [
        window(col("event_timestamp"), WINDOW_DURATION)
    ]

    grouping.extend([col(column) for column in group_columns])

    result = df.groupBy(*grouping).agg(
        count(lit(1)).alias("total_customers"),
        sum(
            when(col("churn_flag") == 1, 1).otherwise(0)
        ).alias("churned_customers"),
        sum(
            when(col("churn_flag") == 0, 1).otherwise(0)
        ).alias("active_customers"),
    )

    result = result.withColumn(
        "churn_rate",
        round(
            col("churned_customers") / col("total_customers") * 100,
            2,
        ),
    )

    return result


def build_churn_analytics(processed_df: DataFrame) -> dict:
    """
    Build all churn analytics from the processed customer stream.
    """

    # Add event-time watermark to manage streaming state.
    stream_df = processed_df.withWatermark(
        "event_timestamp",
        WATERMARK_DELAY,
    )

    analytics = {}

    # 1. Overall churn metrics over time.
    analytics["overall_metrics"] = calculate_churn_metrics(
        stream_df
    )

    # 2. Demographic analysis.
    analytics["churn_by_age"] = calculate_churn_metrics(
        stream_df,
        ["age_group"],
    )

    analytics["churn_by_gender"] = calculate_churn_metrics(
        stream_df,
        ["gender"],
    )

    analytics["churn_by_location"] = calculate_churn_metrics(
        stream_df,
        ["location"],
    )

    analytics["churn_by_income"] = calculate_churn_metrics(
        stream_df,
        ["income_level"],
    )

    # 3. Customer support analysis.
    analytics["churn_by_support"] = calculate_churn_metrics(
        stream_df,
        ["support_category"],
    )

    analytics["churn_by_service_calls"] = calculate_churn_metrics(
        stream_df,
        ["customer_service_calls"],
    )

    analytics["churn_by_complaints"] = calculate_churn_metrics(
        stream_df,
        ["complaints_count"],
    )

    # 4. Billing and payment analysis.
    analytics["churn_by_payment_method"] = calculate_churn_metrics(
        stream_df,
        ["payment_method"],
    )

    analytics["churn_by_charge_category"] = calculate_churn_metrics(
        stream_df,
        ["charge_category"],
    )

    # 5. Customer behavior analysis.
    analytics["churn_by_usage"] = calculate_churn_metrics(
        stream_df,
        ["usage_category"],
    )

    analytics["churn_by_purchase"] = calculate_churn_metrics(
        stream_df,
        ["purchase_category"],
    )

    return analytics
