# Dashboard Layer

The dashboard consumes only the curated datasets produced by Spark.

## Input Files

| File | Purpose |
|---|---|
| `curated_customers.csv` | Customer-level risk and recoverable amount |
| `curated_subscriptions.csv` | Subscription-level signals, score, and reasons |
| `curated_merchants.csv` | Merchant-level aggregation |

## Recommended Power BI Pages

### Executive Overview

Use KPI cards for total paid, estimated recoverable amount, high-risk customers, and high-risk subscriptions. Add a stacked column chart showing customer count by `customer_risk_level` and a bar chart showing recoverable amount by merchant.

### Customer Risk

Use a table containing `customer_id`, `total_paid`, `estimated_recoverable_amount`, `customer_risk_score`, `customer_risk_level`, `unused_subscriptions`, and `price_creep_subscriptions`. Add slicers for risk level and merchant through the subscription table.

### Subscription Investigation

Use `risk_level`, `risk_score`, `risk_reasons`, `merchant`, `category`, `total_paid`, `max_price_increase_pct`, `failed_payment_count`, and `last_usage_date`. This page makes the model explainable.

### Merchant Overview

Use `merchant`, `category`, `total_paid`, `customer_count`, `subscription_count`, `high_risk_subscriptions`, `avg_price_increase_pct`, and `unused_subscriptions`.

## Suggested Relationships

Create a one-to-many relationship from `curated_customers[customer_id]` to `curated_subscriptions[customer_id]`. Merchant analysis can use a single-direction relationship from a merchant dimension if one is created; otherwise use the merchant field directly in visuals.
