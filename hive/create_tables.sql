CREATE DATABASE IF NOT EXISTS silent_leak;
USE silent_leak;

CREATE EXTERNAL TABLE IF NOT EXISTS risk_subscriptions (
  customer_id STRING,
  subscription_id STRING,
  merchant STRING,
  category STRING,
  plan STRING,
  billing_cycle STRING,
  transaction_count BIGINT,
  total_paid DOUBLE,
  max_charge DOUBLE,
  avg_price_increase_pct DOUBLE,
  price_creep_flag INT,
  unused_flag INT,
  cancelled_billing_flag INT,
  failed_payment_count BIGINT,
  last_transaction_date DATE,
  last_usage_date DATE,
  failed_payments_flag INT,
  subscription_risk_score INT,
  risk_level STRING,
  risk_reasons STRING,
  subscription_count BIGINT,
  duplicate_subscription_flag INT
)
STORED AS PARQUET
LOCATION 'hdfs:///data/silent_leak/batch/risk_subscriptions';

CREATE EXTERNAL TABLE IF NOT EXISTS risk_customers (
  customer_id STRING,
  total_paid DOUBLE,
  subscription_count BIGINT,
  merchant_count BIGINT,
  high_risk_subscriptions BIGINT,
  medium_risk_subscriptions BIGINT,
  price_creep_subscriptions BIGINT,
  unused_subscriptions BIGINT,
  cancelled_billing_cases BIGINT,
  failed_payment_cases BIGINT,
  duplicate_subscription_cases BIGINT,
  estimated_leak_amount DOUBLE,
  customer_risk_score BIGINT,
  risk_level STRING
)
STORED AS PARQUET
LOCATION 'hdfs:///data/silent_leak/batch/risk_customers';

CREATE EXTERNAL TABLE IF NOT EXISTS merchant_summary (
  merchant STRING,
  category STRING,
  total_paid DOUBLE,
  customer_count BIGINT,
  subscription_count BIGINT,
  high_risk_subscriptions BIGINT,
  avg_price_increase_pct DOUBLE,
  unused_subscriptions BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs:///data/silent_leak/batch/merchant_summary';

SELECT risk_level, COUNT(*) AS customers, SUM(estimated_leak_amount) AS estimated_leak
FROM risk_customers
GROUP BY risk_level
ORDER BY estimated_leak DESC;
