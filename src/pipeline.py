"""Silent Subscription Leak Detector - architecture-aligned PySpark pipeline.

Flow: CSV -> HDFS -> Spark/PySpark -> cleaning/transformation -> feature engineering
-> leak detection/risk scoring -> curated dataset -> Hive/SQL and dashboard outputs.
"""
import argparse
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T


SOURCE_COLUMNS = [
    'transaction_id', 'customer_id', 'customer_age', 'customer_gender',
    'country', 'city', 'subscription_id', 'merchant', 'category', 'plan',
    'billing_cycle', 'subscription_start_date', 'transaction_date', 'amount',
    'original_price', 'payment_method', 'transaction_status',
    'subscription_status', 'last_usage_date'
]


def clean_and_transform(df: DataFrame) -> DataFrame:
    """Standardize names/types, remove impossible records, and derive valid dates."""
    renamed = [F.col(c).alias(c.replace('\ufeff', '')) for c in df.columns]
    df = df.select(*renamed)
    for c in ['subscription_start_date', 'transaction_date', 'last_usage_date']:
        df = df.withColumn(c, F.to_date(F.col(c)))
    for c in ['customer_age', 'amount', 'original_price']:
        df = df.withColumn(c, F.col(c).cast('double'))
    df = (df.dropDuplicates(['transaction_id'])
            .filter(F.col('transaction_id').isNotNull())
            .filter(F.col('customer_id').isNotNull())
            .filter(F.col('subscription_id').isNotNull())
            .filter(F.col('amount') >= 0)
            .filter(F.col('original_price') >= 0)
            .filter(F.col('transaction_date') >= F.col('subscription_start_date')))
    # Historical records can contain usage before the subscription start; retain the row
    # but null the invalid usage date rather than deleting a financial transaction.
    df = df.withColumn(
        'last_usage_date',
        F.when(F.col('last_usage_date') >= F.col('subscription_start_date'), F.col('last_usage_date'))
    )
    return df


def engineer_features(df: DataFrame) -> DataFrame:
    """Create interpretable subscription-level features from cleaned transactions."""
    return (df.withColumn(
                'price_increase_pct',
                F.when(F.col('original_price') > 0,
                       (F.col('amount') - F.col('original_price')) / F.col('original_price') * 100)
                 .otherwise(F.lit(0.0)))
            .withColumn('days_since_last_usage',
                        F.datediff(F.col('transaction_date'), F.col('last_usage_date')))
            .withColumn('is_success', (F.col('transaction_status') == 'Success').cast('int'))
            .withColumn('is_failed', (F.col('transaction_status') == 'Failed').cast('int'))
            .withColumn('is_refunded', (F.col('transaction_status') == 'Refunded').cast('int'))
            .withColumn('is_cancelled_billing',
                        ((F.col('subscription_status') == 'Cancelled') &
                         (F.col('transaction_status') == 'Success')).cast('int'))
            .withColumn('is_price_creep', (F.col('price_increase_pct') >= 10).cast('int'))
            .withColumn('is_unused', (F.col('days_since_last_usage') >= 60).cast('int')))


def detect_leak_and_score(df: DataFrame) -> DataFrame:
    """Aggregate to subscription grain, detect leak signals, and assign explainable risk."""
    keys = ['customer_id', 'subscription_id', 'merchant', 'category', 'plan', 'billing_cycle']
    subscriptions = (df.groupBy(*keys)
        .agg(F.count('*').alias('transaction_count'),
             F.sum(F.when(F.col('is_success') == 1, F.col('amount')).otherwise(0)).alias('total_paid'),
             F.max('transaction_date').alias('last_transaction_date'),
             F.max('last_usage_date').alias('last_usage_date'),
             F.max('price_increase_pct').alias('max_price_increase_pct'),
             F.avg('price_increase_pct').alias('avg_price_increase_pct'),
             F.max('is_price_creep').alias('price_creep_flag'),
             F.max('is_unused').alias('unused_flag'),
             F.max('is_cancelled_billing').alias('cancelled_billing_flag'),
             F.sum('is_failed').alias('failed_payment_count'),
             F.sum('is_refunded').alias('refund_count'))
        .withColumn('failed_payments_flag', (F.col('failed_payment_count') >= 3).cast('int'))
        .withColumn('leak_signal_count',
                    F.col('price_creep_flag') + F.col('unused_flag') +
                    F.col('cancelled_billing_flag') + F.col('failed_payments_flag'))
        .withColumn('risk_score',
                    F.col('price_creep_flag') * 30 + F.col('unused_flag') * 30 +
                    F.col('cancelled_billing_flag') * 40 + F.col('failed_payments_flag') * 20)
        .withColumn('risk_level', F.when(F.col('risk_score') >= 60, 'HIGH')
                    .when(F.col('risk_score') >= 30, 'MEDIUM').otherwise('LOW'))
        .withColumn('risk_reasons', F.concat_ws('; ',
                    F.when(F.col('price_creep_flag') == 1, F.lit('PRICE_CREEP')),
                    F.when(F.col('unused_flag') == 1, F.lit('UNUSED_SUBSCRIPTION')),
                    F.when(F.col('cancelled_billing_flag') == 1, F.lit('CANCELLED_BILLING')),
                    F.when(F.col('failed_payments_flag') == 1, F.lit('FAILED_PAYMENTS'))))
        .withColumn('estimated_recoverable_amount',
                    F.when(F.col('unused_flag') == 1, F.col('total_paid')).otherwise(F.lit(0.0))))
    return subscriptions


def build_customer_curated(subscriptions: DataFrame) -> DataFrame:
    """Build a customer-level curated table for Hive and dashboard consumption."""
    return (subscriptions.groupBy('customer_id')
        .agg(F.sum('total_paid').alias('total_paid'),
             F.sum('estimated_recoverable_amount').alias('estimated_recoverable_amount'),
             F.countDistinct('subscription_id').alias('subscription_count'),
             F.countDistinct('merchant').alias('merchant_count'),
             F.sum(F.when(F.col('risk_level') == 'HIGH', 1).otherwise(0)).alias('high_risk_subscriptions'),
             F.sum(F.when(F.col('risk_level') == 'MEDIUM', 1).otherwise(0)).alias('medium_risk_subscriptions'),
             F.sum('price_creep_flag').alias('price_creep_subscriptions'),
             F.sum('unused_flag').alias('unused_subscriptions'),
             F.sum('cancelled_billing_flag').alias('cancelled_billing_cases'),
             F.sum('failed_payments_flag').alias('failed_payment_cases'))
        .withColumn('customer_risk_score',
             F.when(F.col('high_risk_subscriptions') > 0, 30).otherwise(0) +
             F.when(F.col('unused_subscriptions') >= 2, 20).otherwise(0) +
             F.when(F.col('price_creep_subscriptions') >= 2, 20).otherwise(0) +
             F.when(F.col('cancelled_billing_cases') > 0, 25).otherwise(0) +
             F.when(F.col('failed_payment_cases') > 0, 15).otherwise(0))
        .withColumn('customer_risk_level', F.when(F.col('customer_risk_score') >= 60, 'HIGH')
                    .when(F.col('customer_risk_score') >= 30, 'MEDIUM').otherwise('LOW')))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True, help='CSV path, local or HDFS')
    parser.add_argument('--input-format', default='csv', choices=['csv', 'parquet'])
    parser.add_argument('--output', required=True, help='Curated output root, local or HDFS')
    args = parser.parse_args()
    spark = SparkSession.builder.appName('SilentSubscriptionLeakDetector').enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    if args.input_format == 'csv':
        raw = spark.read.option('header', True).option('inferSchema', True).csv(args.input)
    else:
        raw = spark.read.parquet(args.input)
    cleaned = clean_and_transform(raw)
    features = engineer_features(cleaned)
    subscriptions = detect_leak_and_score(features)
    customers = build_customer_curated(subscriptions)
    merchants = (subscriptions.groupBy('merchant', 'category')
        .agg(F.sum('total_paid').alias('total_paid'),
             F.countDistinct('customer_id').alias('customer_count'),
             F.countDistinct('subscription_id').alias('subscription_count'),
             F.sum(F.when(F.col('risk_level') == 'HIGH', 1).otherwise(0)).alias('high_risk_subscriptions'),
             F.avg('avg_price_increase_pct').alias('avg_price_increase_pct'),
             F.sum('unused_flag').alias('unused_subscriptions')))
    cleaned.write.mode('overwrite').parquet(f'{args.output}/cleaned_transactions')
    subscriptions.write.mode('overwrite').parquet(f'{args.output}/curated_subscriptions')
    customers.write.mode('overwrite').parquet(f'{args.output}/curated_customers')
    merchants.write.mode('overwrite').parquet(f'{args.output}/curated_merchants')
    spark.stop()


if __name__ == '__main__':
    main()
