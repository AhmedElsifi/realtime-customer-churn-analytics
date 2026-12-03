"""
Responsibilities:
    1. Validation          — catch what NiFi does NOT catch
    2. Transformation      — minimal defensive cleanup (NiFi already standardized)
    3. Feature engineering — analytical columns for Jana's churn analytics
    4. Orchestration       — one function for main.py: process_customer_stream()

Input:
    Streaming DataFrame from read_customer_stream(spark) — 23 columns typed
    by spark/schemas/customer_schema.py, sourced from Kafka topic
    `customer_processed`.

Output:
    Streaming DataFrame with 30 columns:
        - 23 original columns (invalid rows filtered out)
        - churn_flag          (int 0/1)
        - days_since_signup   (int)
        - age_group, charge_category, support_category,
          usage_category, purchase_category (string)

All functions are pure DataFrame transformations and streaming-safe
(no .count(), .show(), .collect(), or other actions inside this module).
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, trim, abs, months_between, to_date, datediff
)


# Configuration constants — agree with the team before production use

NAME_REGEX = r"^[A-Za-z\u0600-\u06FF\s\-'\.\,]{2,100}$"

AGE_MIN = 18
AGE_MAX = 80

MAX_TOTAL_CHARGES      = 100_000
MAX_SERVICE_DURATION   = 600
MAX_SERVICE_CALLS      = 50
MAX_COMPLAINTS         = 50
MAX_CALLS              = 10_000
MAX_MESSAGES           = 100_000
MAX_PURCHASES          = 10_000
MAX_DATA_USAGE_GB      = 500
MAX_PURCHASE_FREQUENCY = 30

CHARGE_TOLERANCE_PCT        = 0.20
CHARGE_TOLERANCE_ABS        = 100
SIGNUP_TOLERANCE_MONTHS     = 3
PURCHASE_FREQ_TOLERANCE_PCT = 0.50

AGE_BINS            = [26, 36, 46, 56]     
CHARGE_LOW_MAX      = 50.0
CHARGE_MEDIUM_MAX   = 100.0
SUPPORT_RARE_MAX    = 1
SUPPORT_NORMAL_MAX  = 4
USAGE_LOW_MAX_GB    = 10.0
USAGE_MEDIUM_MAX_GB = 50.0
PURCHASE_LOW_MAX    = 5
PURCHASE_MEDIUM_MAX = 15

# 1. Validation — target only the gaps below NiFi


def validate_customers(df: DataFrame) -> DataFrame:
    """
    Add `is_valid` (bool) and `rejection_reason` (string or null).

    Catches:
        - Missing or malformed customer_name
        - Missing or out-of-range age
        - Missing required numeric values
        - Unrealistic numeric outliers
        - Cross-field inconsistencies

    Cross-field rules are provisional and must be confirmed
    with the team before production use.
    """

    # --- Customer name -----------------------------------------------
    name_is_null = (
        col("customer_name").isNull() |
        (trim(col("customer_name")) == "")
    )
    name_bad_format = ~col("customer_name").rlike(NAME_REGEX)

    # --- Age ---------------------------------------------------------
    age_bad = (
        col("age").isNull() |
        ~col("age").between(AGE_MIN, AGE_MAX)
    )

    # --- Required numeric fields ------------------------------------
    total_charges_bad = col("total_charges").isNull() | (
        col("total_charges") > MAX_TOTAL_CHARGES
    )

    duration_bad = col("service_duration_months").isNull() | (
        (col("service_duration_months") <= 0) |
        (col("service_duration_months") > MAX_SERVICE_DURATION)
    )

    svc_calls_bad = col("customer_service_calls").isNull() | (
        (col("customer_service_calls") < 0) |
        (col("customer_service_calls") > MAX_SERVICE_CALLS)
    )

    complaints_bad = col("complaints_count").isNull() | (
        (col("complaints_count") < 0) |
        (col("complaints_count") > MAX_COMPLAINTS)
    )

    calls_bad = col("calls_count").isNull() | (
        (col("calls_count") < 0) |
        (col("calls_count") > MAX_CALLS)
    )

    messages_bad = col("messages_count").isNull() | (
        (col("messages_count") < 0) |
        (col("messages_count") > MAX_MESSAGES)
    )

    purchases_bad = col("purchases_count").isNull() | (
        (col("purchases_count") < 0) |
        (col("purchases_count") > MAX_PURCHASES)
    )

    data_usage_bad = col("data_usage_gb").isNull() | (
        (col("data_usage_gb") < 0) |
        (col("data_usage_gb") > MAX_DATA_USAGE_GB)
    )

    purchase_freq_bad = col("purchase_frequency").isNull() | (
        (col("purchase_frequency") < 0) |
        (col("purchase_frequency") > MAX_PURCHASE_FREQUENCY)
    )

    # --- Cross-field consistency ------------------------------------
    expected_total = (
        col("monthly_charges") * col("service_duration_months")
    )

    total_mismatch = (
        col("monthly_charges").isNotNull() &
        col("total_charges").isNotNull() &
        col("service_duration_months").isNotNull() &
        (
            abs(col("total_charges") - expected_total)
            > abs(expected_total) * CHARGE_TOLERANCE_PCT
            + CHARGE_TOLERANCE_ABS
        )
    )

    months_since_signup = months_between(
        to_date(col("event_timestamp")),
        col("signup_date")
    )

    duration_mismatch = (
        col("event_timestamp").isNotNull() &
        col("signup_date").isNotNull() &
        col("service_duration_months").isNotNull() &
        (
            abs(
                col("service_duration_months") - months_since_signup
            ) > SIGNUP_TOLERANCE_MONTHS
        )
    )

    expected_freq = (
        col("purchases_count") /
        col("service_duration_months").cast("double")
    )

    freq_mismatch = (
        col("service_duration_months") > 0
    ) & (
        col("purchases_count").isNotNull() &
        col("purchase_frequency").isNotNull() &
        (
            abs(col("purchase_frequency") - expected_freq)
            > abs(expected_freq) * PURCHASE_FREQ_TOLERANCE_PCT + 1
        )
    )

    # --- Combine validation rules -----------------------------------
    df = df.withColumn(
        "is_valid",
        ~(
            name_is_null |
            name_bad_format |
            age_bad |
            total_charges_bad |
            duration_bad |
            svc_calls_bad |
            complaints_bad |
            calls_bad |
            messages_bad |
            purchases_bad |
            data_usage_bad |
            purchase_freq_bad |
            total_mismatch |
            duration_mismatch |
            freq_mismatch
        )
    )

    # --- First rejection reason -------------------------------------
    df = df.withColumn(
        "rejection_reason",
        when(name_is_null, "missing_customer_name")
        .when(name_bad_format, "bad_customer_name_format")
        .when(age_bad, "age_missing_or_out_of_range")
        .when(total_charges_bad, "total_charges_missing_or_too_high")
        .when(duration_bad, "service_duration_missing_or_out_of_range")
        .when(svc_calls_bad, "service_calls_missing_or_out_of_range")
        .when(complaints_bad, "complaints_missing_or_out_of_range")
        .when(calls_bad, "calls_missing_or_out_of_range")
        .when(messages_bad, "messages_missing_or_out_of_range")
        .when(purchases_bad, "purchases_missing_or_out_of_range")
        .when(data_usage_bad, "data_usage_missing_or_out_of_range")
        .when(purchase_freq_bad, "purchase_frequency_missing_or_out_of_range")
        .when(total_mismatch, "total_charges_inconsistent")
        .when(duration_mismatch, "service_duration_inconsistent")
        .when(freq_mismatch, "purchase_frequency_inconsistent")
        .otherwise(None)
    )

    return df

# 2. Transformation — minimal on purpose

def transform_customers(df: DataFrame) -> DataFrame:
    """
    Added derived fields:
        churn_flag         — 1 if churn_status == "Yes", else 0
                             (makes avg(churn_flag) = churn rate trivially)
        days_since_signup  — days between event_timestamp and signup_date
                             (tenure signal for Jana's churn analysis)
    """
    return (
        df
        .filter(col("is_valid"))
        .drop("is_valid", "rejection_reason")

        # Defensive trim
        .withColumn("customer_name",    trim(col("customer_name")))
        .withColumn("gender",           trim(col("gender")))
        .withColumn("location",         trim(col("location")))
        .withColumn("income_level",     trim(col("income_level")))
        .withColumn("contract_type",    trim(col("contract_type")))
        .withColumn("internet_service", trim(col("internet_service")))
        .withColumn("payment_method",   trim(col("payment_method")))
        .withColumn("churn_status",     trim(col("churn_status")))

        # Numeric churn flag for easy aggregation
        .withColumn("churn_flag",
                    when(col("churn_status") == "Yes", 1).otherwise(0))

        # Days between signup and the event — useful for tenure-vs-churn analysis
        .withColumn("days_since_signup",
                    datediff(to_date(col("event_timestamp")), col("signup_date")))
    )

# 3. Feature engineering

def add_features(df: DataFrame) -> DataFrame:
    """
    Added columns:
        - age_group
        - charge_category
        - support_category
        - usage_category
        - purchase_category
    """
    return (
        df
        .withColumn("age_group",
            when(col("age") < AGE_BINS[0], "18-25")
            .when(col("age") < AGE_BINS[1], "26-35")
            .when(col("age") < AGE_BINS[2], "36-45")
            .when(col("age") < AGE_BINS[3], "46-55")
            .otherwise("56+"))

        .withColumn("charge_category",
            when(col("monthly_charges") < CHARGE_LOW_MAX, "Low")
            .when(col("monthly_charges") < CHARGE_MEDIUM_MAX, "Medium")
            .otherwise("High"))

        .withColumn("support_category",
            when(col("customer_service_calls") <= SUPPORT_RARE_MAX, "Rare")
            .when(col("customer_service_calls") <= SUPPORT_NORMAL_MAX, "Normal")
            .otherwise("Frequent"))

        .withColumn("usage_category",
            when(col("data_usage_gb") < USAGE_LOW_MAX_GB, "Low")
            .when(col("data_usage_gb") < USAGE_MEDIUM_MAX_GB, "Medium")
            .otherwise("High"))

        .withColumn("purchase_category",
            when(col("purchases_count") < PURCHASE_LOW_MAX, "Low")
            .when(col("purchases_count") < PURCHASE_MEDIUM_MAX, "Medium")
            .otherwise("High"))
    )

# 4. Orchestrator — the single function main.py calls

def process_customer_stream(customer_df: DataFrame) -> DataFrame:
    """
    Input:  streaming DataFrame from read_customer_stream(spark)
            (23 columns typed by spark/schemas/customer_schema.py)

    Output: streaming DataFrame with 30 columns:
              - 23 original columns (invalid rows filtered out)
              - churn_flag          (IntegerType, 0/1)
              - days_since_signup   (IntegerType)
              - age_group           (StringType)
              - charge_category     (StringType)
              - support_category    (StringType)
              - usage_category      (StringType)
              - purchase_category   (StringType)
    """
    validated   = validate_customers(customer_df)
    transformed = transform_customers(validated)
    enriched    = add_features(transformed)
    return enriched