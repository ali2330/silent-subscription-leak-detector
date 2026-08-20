CREATE DATABASE IF NOT EXISTS silent_subscription_leaks;
USE silent_subscription_leaks;

CREATE EXTERNAL TABLE IF NOT EXISTS curated_subscriptions (
  customer_id STRING,
  subscription_id STRING,
  merchant STRING,
  category STRING,
  plan STRING,
  billing_cycle STRING,
  transaction_count BIGINT,
  total_paid DOUBLE,
  last_transaction_date DATE,
  last_usage_date DATE,
  max_price_increase_pct DOUBLE,
  avg_price_increase_pct DOUBLE,
  price_creep_flag INT,
  unused_flag INT,
  cancelled_billing_flag INT,
  failed_payment_count BIGINT,
  refund_count BIGINT,
  failed_payments_flag INT,
  leak_signal_count INT,
  risk_score INT,
  risk_level STRING,
  risk_reasons STRING,
  estimated_recoverable_amount DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs:///data/silent_leak/curated/curated_subscriptions';

CREATE EXTERNAL TABLE IF NOT EXISTS curated_customers (
  customer_id STRING,
  total_paid DOUBLE,
  estimated_recoverable_amount DOUBLE,
  subscription_count BIGINT,
  merchant_count BIGINT,
  high_risk_subscriptions BIGINT,
  medium_risk_subscriptions BIGINT,
  price_creep_subscriptions BIGINT,
  unused_subscriptions BIGINT,
  cancelled_billing_cases BIGINT,
  failed_payment_cases BIGINT,
  customer_risk_score INT,
  customer_risk_level STRING
)
STORED AS PARQUET
LOCATION 'hdfs:///data/silent_leak/curated/curated_customers';

CREATE EXTERNAL TABLE IF NOT EXISTS curated_merchants (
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
LOCATION 'hdfs:///data/silent_leak/curated/curated_merchants';

-- Dashboard-ready analytical views.
CREATE VIEW IF NOT EXISTS v_customer_risk_summary AS
SELECT customer_risk_level, COUNT(*) AS customer_count,
       SUM(total_paid) AS total_paid,
       SUM(estimated_recoverable_amount) AS estimated_recoverable_amount
FROM curated_customers
GROUP BY customer_risk_level;

CREATE VIEW IF NOT EXISTS v_top_leak_subscriptions AS
SELECT customer_id, subscription_id, merchant, category,
       risk_level, risk_score, risk_reasons,
       total_paid, estimated_recoverable_amount
FROM curated_subscriptions
WHERE risk_level IN ('HIGH', 'MEDIUM')
ORDER BY estimated_recoverable_amount DESC;
