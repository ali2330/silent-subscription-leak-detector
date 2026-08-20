import argparse
from pyspark.sql import SparkSession, functions as F, Window


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--input', required=True, help='CSV or Parquet input path')
    p.add_argument('--format', default='csv', choices=['csv', 'parquet'])
    p.add_argument('--output', required=True)
    args = p.parse_args()

    spark = (SparkSession.builder.appName('SilentSubscriptionLeakDetectorBatch')
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel('WARN')

    if args.format == 'csv':
        df = spark.read.option('header', True).option('inferSchema', True).csv(args.input)
    else:
        df = spark.read.parquet(args.input)

    df = (df.withColumn('transaction_date', F.to_date('transaction_date'))
            .withColumn('last_usage_date', F.to_date('last_usage_date'))
            .withColumn('subscription_start_date', F.to_date('subscription_start_date'))
            .withColumn('amount', F.col('amount').cast('double'))
            .withColumn('original_price', F.col('original_price').cast('double'))
            .withColumn('price_increase_pct', F.when(F.col('original_price') > 0,
                    (F.col('amount') - F.col('original_price')) / F.col('original_price') * 100).otherwise(0.0))
            .withColumn('days_since_usage', F.datediff(F.col('transaction_date'), F.col('last_usage_date')))
            .withColumn('price_creep_flag', (F.col('price_increase_pct') >= 10).cast('int'))
            .withColumn('unused_flag', (F.col('days_since_usage') >= 60).cast('int'))
            .withColumn('cancelled_billing_flag', ((F.col('subscription_status') == 'Cancelled') &
                    (F.col('transaction_status') == 'Success')).cast('int'))
            .withColumn('failed_payment_flag', (F.col('transaction_status') == 'Failed').cast('int'))
            .withColumn('successful_amount', F.when(F.col('transaction_status') == 'Success', F.col('amount')).otherwise(0.0)))

    subscription = (df.groupBy('customer_id', 'subscription_id', 'merchant', 'category', 'plan', 'billing_cycle')
        .agg(F.count('*').alias('transaction_count'),
             F.sum('successful_amount').alias('total_paid'),
             F.max('amount').alias('max_charge'),
             F.avg('price_increase_pct').alias('avg_price_increase_pct'),
             F.max('price_creep_flag').alias('price_creep_flag'),
             F.max('unused_flag').alias('unused_flag'),
             F.max('cancelled_billing_flag').alias('cancelled_billing_flag'),
             F.sum('failed_payment_flag').alias('failed_payment_count'),
             F.max('transaction_date').alias('last_transaction_date'),
             F.max('last_usage_date').alias('last_usage_date'))
        .withColumn('failed_payments_flag', (F.col('failed_payment_count') >= 3).cast('int'))
        .withColumn('subscription_risk_score',
            F.col('price_creep_flag') * 30 + F.col('unused_flag') * 30 +
            F.col('cancelled_billing_flag') * 40 + F.col('failed_payments_flag') * 20)
        .withColumn('risk_level', F.when(F.col('subscription_risk_score') >= 60, 'HIGH')
            .when(F.col('subscription_risk_score') >= 30, 'MEDIUM').otherwise('LOW'))
        .withColumn('risk_reasons', F.concat_ws('; ',
            F.when(F.col('price_creep_flag') == 1, F.lit('PRICE_CREEP')),
            F.when(F.col('unused_flag') == 1, F.lit('UNUSED_SUBSCRIPTION')),
            F.when(F.col('cancelled_billing_flag') == 1, F.lit('CANCELLED_BILLING')),
            F.when(F.col('failed_payments_flag') == 1, F.lit('FAILED_PAYMENTS')))))

    duplicate = (subscription.groupBy('customer_id', 'merchant')
        .agg(F.countDistinct('subscription_id').alias('subscription_count'))
        .withColumn('duplicate_subscription_flag', (F.col('subscription_count') > 1).cast('int')))
    subscription = (subscription.join(duplicate, ['customer_id', 'merchant'], 'left')
        .withColumn('subscription_risk_score', F.col('subscription_risk_score') + F.col('duplicate_subscription_flag') * 25)
        .withColumn('risk_level', F.when(F.col('subscription_risk_score') >= 60, 'HIGH')
            .when(F.col('subscription_risk_score') >= 30, 'MEDIUM').otherwise('LOW')))

    customer = (subscription.groupBy('customer_id')
        .agg(F.sum('total_paid').alias('total_paid'),
             F.countDistinct('subscription_id').alias('subscription_count'),
             F.countDistinct('merchant').alias('merchant_count'),
             F.sum(F.when(F.col('risk_level') == 'HIGH', 1).otherwise(0)).alias('high_risk_subscriptions'),
             F.sum(F.when(F.col('risk_level') == 'MEDIUM', 1).otherwise(0)).alias('medium_risk_subscriptions'),
             F.sum('price_creep_flag').alias('price_creep_subscriptions'),
             F.sum('unused_flag').alias('unused_subscriptions'),
             F.sum('cancelled_billing_flag').alias('cancelled_billing_cases'),
             F.sum('failed_payments_flag').alias('failed_payment_cases'),
             F.sum(F.when(F.col('duplicate_subscription_flag') == 1, 1).otherwise(0)).alias('duplicate_subscription_cases'))
        .withColumn('estimated_leak_amount',
            F.col('total_paid') * F.when(F.col('high_risk_subscriptions') > 0, 0.25).otherwise(0.0))
        .withColumn('customer_risk_score',
            F.when(F.col('high_risk_subscriptions') > 0, 30).otherwise(0) +
            F.when(F.col('unused_subscriptions') >= 2, 20).otherwise(0) +
            F.when(F.col('price_creep_subscriptions') >= 2, 20).otherwise(0) +
            F.when(F.col('cancelled_billing_cases') > 0, 25).otherwise(0) +
            F.when(F.col('failed_payment_cases') > 0, 15).otherwise(0))
        .withColumn('risk_level', F.when(F.col('customer_risk_score') >= 60, 'HIGH')
            .when(F.col('customer_risk_score') >= 30, 'MEDIUM').otherwise('LOW')))

    merchant = (subscription.groupBy('merchant', 'category')
        .agg(F.sum('total_paid').alias('total_paid'),
             F.countDistinct('customer_id').alias('customer_count'),
             F.countDistinct('subscription_id').alias('subscription_count'),
             F.sum(F.when(F.col('risk_level') == 'HIGH', 1).otherwise(0)).alias('high_risk_subscriptions'),
             F.avg('avg_price_increase_pct').alias('avg_price_increase_pct'),
             F.sum('unused_flag').alias('unused_subscriptions')))

    subscription.write.mode('overwrite').parquet(f'{args.output}/risk_subscriptions')
    customer.write.mode('overwrite').parquet(f'{args.output}/risk_customers')
    merchant.write.mode('overwrite').parquet(f'{args.output}/merchant_summary')
    spark.stop()


if __name__ == '__main__':
    main()
