import argparse
from pathlib import Path
import pandas as pd


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--input', required=True)
    p.add_argument('--outdir', required=True)
    args = p.parse_args()
    out = Path(args.outdir)
    out.mkdir(parents=True, exist_ok=True)
    usecols = ['customer_id','subscription_id','merchant','category','plan','billing_cycle','transaction_date','amount','original_price','transaction_status','subscription_status','last_usage_date']
    parts = []
    for ch in pd.read_csv(args.input, usecols=usecols, chunksize=200_000, low_memory=False):
        ch['transaction_date'] = pd.to_datetime(ch['transaction_date'])
        ch['last_usage_date'] = pd.to_datetime(ch['last_usage_date'])
        ch['amount'] = pd.to_numeric(ch['amount'])
        ch['original_price'] = pd.to_numeric(ch['original_price'])
        ch['price_increase_pct'] = ((ch['amount'] - ch['original_price']) / ch['original_price'].replace(0, pd.NA) * 100).fillna(0)
        ch['days_since_usage'] = (ch['transaction_date'] - ch['last_usage_date']).dt.days
        ch['price_creep_flag'] = (ch['price_increase_pct'] >= 10).astype(int)
        ch['unused_flag'] = (ch['days_since_usage'] >= 60).astype(int)
        ch['cancelled_billing_flag'] = ((ch['subscription_status'].eq('Cancelled')) & ch['transaction_status'].eq('Success')).astype(int)
        ch['failed_payment_flag'] = ch['transaction_status'].eq('Failed').astype(int)
        ch['successful_amount'] = ch['amount'].where(ch['transaction_status'].eq('Success'), 0)
        parts.append(ch)
    df = pd.concat(parts, ignore_index=True)
    keys = ['customer_id','subscription_id','merchant','category','plan','billing_cycle']
    sub = df.groupby(keys, as_index=False).agg(transaction_count=('subscription_id','size'), total_paid=('successful_amount','sum'), max_charge=('amount','max'), avg_price_increase_pct=('price_increase_pct','mean'), price_creep_flag=('price_creep_flag','max'), unused_flag=('unused_flag','max'), cancelled_billing_flag=('cancelled_billing_flag','max'), failed_payment_count=('failed_payment_flag','sum'), last_transaction_date=('transaction_date','max'), last_usage_date=('last_usage_date','max'))
    sub['failed_payments_flag'] = (sub['failed_payment_count'] >= 3).astype(int)
    dup = sub.groupby(['customer_id','merchant'])['subscription_id'].nunique().rename('subscription_count').reset_index()
    dup['duplicate_subscription_flag'] = (dup['subscription_count'] > 1).astype(int)
    sub = sub.merge(dup, on=['customer_id','merchant'], how='left')
    sub['subscription_risk_score'] = sub['price_creep_flag']*30 + sub['unused_flag']*30 + sub['cancelled_billing_flag']*40 + sub['failed_payments_flag']*20
    sub['risk_level'] = pd.cut(sub['subscription_risk_score'], [-1,29,59,10**9], labels=['LOW','MEDIUM','HIGH'])
    reasons = []
    for _, r in sub.iterrows():
        reasons.append('; '.join([x for x, flag in [('PRICE_CREEP',r.price_creep_flag),('UNUSED_SUBSCRIPTION',r.unused_flag),('CANCELLED_BILLING',r.cancelled_billing_flag),('FAILED_PAYMENTS',r.failed_payments_flag),('DUPLICATE_SUBSCRIPTION',r.duplicate_subscription_flag)] if flag]))
    sub['risk_reasons'] = reasons
    customer = sub.groupby('customer_id', as_index=False).agg(total_paid=('total_paid','sum'), subscription_count=('subscription_id','nunique'), merchant_count=('merchant','nunique'), high_risk_subscriptions=('risk_level',lambda s:(s=='HIGH').sum()), medium_risk_subscriptions=('risk_level',lambda s:(s=='MEDIUM').sum()), price_creep_subscriptions=('price_creep_flag','sum'), unused_subscriptions=('unused_flag','sum'), cancelled_billing_cases=('cancelled_billing_flag','sum'), failed_payment_cases=('failed_payments_flag','sum'), duplicate_subscription_cases=('duplicate_subscription_flag','sum'))
    customer['estimated_leak_amount'] = customer['total_paid'].where(customer['high_risk_subscriptions']>0, 0) * 0.25
    customer['customer_risk_score'] = (customer['high_risk_subscriptions'].gt(0).astype(int)*30 + customer['unused_subscriptions'].ge(2).astype(int)*20 + customer['price_creep_subscriptions'].ge(2).astype(int)*20 + customer['cancelled_billing_cases'].gt(0).astype(int)*25 + customer['failed_payment_cases'].gt(0).astype(int)*15).clip(upper=100)
    customer['risk_level'] = pd.cut(customer['customer_risk_score'], [-1,29,59,10**9], labels=['LOW','MEDIUM','HIGH'])
    merchant = sub.groupby(['merchant','category'], as_index=False).agg(total_paid=('total_paid','sum'), customer_count=('customer_id','nunique'), subscription_count=('subscription_id','nunique'), high_risk_subscriptions=('risk_level',lambda s:(s=='HIGH').sum()), avg_price_increase_pct=('avg_price_increase_pct','mean'), unused_subscriptions=('unused_flag','sum'))
    sub.to_csv(out/'curated_subscriptions.csv', index=False, encoding='utf-8-sig')
    customer.to_csv(out/'curated_customers.csv', index=False, encoding='utf-8-sig')
    merchant.to_csv(out/'curated_merchants.csv', index=False, encoding='utf-8-sig')
    # Backward-compatible aliases for the first prototype version.
    sub.to_csv(out/'risk_subscriptions.csv', index=False, encoding='utf-8-sig')
    customer.to_csv(out/'risk_customers.csv', index=False, encoding='utf-8-sig')
    merchant.to_csv(out/'merchant_summary.csv', index=False, encoding='utf-8-sig')
    print(f'created subscriptions={len(sub):,}, customers={len(customer):,}, merchants={len(merchant):,}')
    print('high_risk_customers=', int((customer.risk_level=='HIGH').sum()))
    print('estimated_leak=', round(customer.estimated_leak_amount.sum(), 2))


if __name__ == '__main__':
    main()
