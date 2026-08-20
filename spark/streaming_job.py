import argparse
from pyspark.sql import SparkSession, functions as F, types as T


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument('--bootstrap-server', default='kafka:29092')
    p.add_argument('--topic', default='subscription_transactions')
    p.add_argument('--checkpoint', default='hdfs://namenode:9000/checkpoints/silent_leak')
    p.add_argument('--output', default='hdfs://namenode:9000/data/silent_leak/events')
    p.add_argument('--starting-offsets', default='earliest')
    return p.parse_args()


def main():
    args = parse_args()
    spark = (SparkSession.builder
             .appName('SilentSubscriptionLeakDetectorStreaming')
             .enableHiveSupport()
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')

    schema = T.StructType([
        T.StructField('transaction_id', T.StringType()),
        T.StructField('customer_id', T.StringType()),
        T.StructField('customer_age', T.IntegerType()),
        T.StructField('customer_gender', T.StringType()),
        T.StructField('country', T.StringType()),
        T.StructField('city', T.StringType()),
        T.StructField('subscription_id', T.StringType()),
        T.StructField('merchant', T.StringType()),
        T.StructField('category', T.StringType()),
        T.StructField('plan', T.StringType()),
        T.StructField('billing_cycle', T.StringType()),
        T.StructField('subscription_start_date', T.StringType()),
        T.StructField('transaction_date', T.StringType()),
        T.StructField('amount', T.DoubleType()),
        T.StructField('original_price', T.DoubleType()),
        T.StructField('payment_method', T.StringType()),
        T.StructField('transaction_status', T.StringType()),
        T.StructField('subscription_status', T.StringType()),
        T.StructField('last_usage_date', T.StringType()),
    ])

    raw = (spark.readStream.format('kafka')
           .option('kafka.bootstrap.servers', args.bootstrap_server)
           .option('subscribe', args.topic)
           .option('startingOffsets', args.starting_offsets)
           .option('failOnDataLoss', 'false')
           .load())

    events = (raw.select(F.from_json(F.col('value').cast('string'), schema).alias('x'))
              .select('x.*')
              .withColumn('subscription_start_date', F.to_date('subscription_start_date'))
              .withColumn('transaction_date', F.to_date('transaction_date'))
              .withColumn('last_usage_date', F.to_date('last_usage_date'))
              .withColumn('amount', F.col('amount').cast('double'))
              .withColumn('original_price', F.col('original_price').cast('double'))
              .withColumn('price_increase_pct', F.when(F.col('original_price') > 0,
                    (F.col('amount') - F.col('original_price')) / F.col('original_price') * 100).otherwise(0.0))
              .withColumn('days_since_usage', F.datediff(F.col('transaction_date'), F.col('last_usage_date')))
              .withColumn('price_creep_flag', (F.col('price_increase_pct') >= 10).cast('int'))
              .withColumn('unused_flag', (F.col('days_since_usage') >= 60).cast('int'))
              .withColumn('cancelled_billing_flag', ((F.col('subscription_status') == 'Cancelled') &
                    (F.col('transaction_status') == 'Success')).cast('int'))
              .withColumn('risk_score', F.col('price_creep_flag') * 30 +
                    F.col('unused_flag') * 30 + F.col('cancelled_billing_flag') * 40)
              .withColumn('risk_level', F.when(F.col('risk_score') >= 60, 'HIGH')
                    .when(F.col('risk_score') >= 30, 'MEDIUM').otherwise('LOW'))
              .withColumn('processed_at', F.current_timestamp()))

    query = (events.writeStream.format('parquet')
             .option('path', args.output)
             .option('checkpointLocation', args.checkpoint)
             .partitionBy('transaction_status')
             .outputMode('append')
             .trigger(processingTime='10 seconds')
             .start())
    query.awaitTermination()


if __name__ == '__main__':
    main()
