# Power BI Model

استورد الملفات الثلاثة من مجلد `output/powerbi`:

| الملف | الغرض |
|---|---|
| `risk_customers.csv` | صفحة Customer Risk وترتيب العملاء حسب الخطر والقيمة المقدرة للتسريب |
| `risk_subscriptions.csv` | صفحة Subscription Investigation لفحص سبب الخطر لكل اشتراك |
| `merchant_summary.csv` | صفحة Merchant Overview لمقارنة التجار والفئات |

استخدم `customer_id` كمفتاح مشترك بين العملاء والاشتراكات. استخدم `merchant` كمفتاح تحليلي بين الاشتراكات وملخص التجار، مع الانتباه إلى أن الفئة قد تختلف إذا كان التاجر لديه أكثر من فئة.

## المقاييس المقترحة

```DAX
Total Paid = SUM(risk_customers[total_paid])

Estimated Silent Leak = SUM(risk_customers[estimated_leak_amount])

High Risk Customers = CALCULATE(COUNTROWS(risk_customers), risk_customers[risk_level] = "HIGH")

High Risk Subscriptions = SUM(risk_customers[high_risk_subscriptions])

Unused Subscriptions = SUM(risk_customers[unused_subscriptions])

Average Customer Risk = AVERAGE(risk_customers[customer_risk_score])
```

## الصفحات

**Executive Overview** يجب أن تعرض إجمالي المدفوعات، القيمة المقدرة للتسريب، عدد العملاء عاليي الخطورة، وتوزيع LOW/MEDIUM/HIGH. استخدم بطاقات KPI ومخطط عمودي حسب التاجر.

**Customer Risk** يجب أن تعرض جدولًا مرتبًا تنازليًا يحتوي على `customer_id` و`total_paid` و`estimated_leak_amount` و`customer_risk_score` وعدد الاشتراكات غير المستخدمة وذات الزيادة السعرية.

**Subscription Investigation** يجب أن تعرض `risk_reasons` و`price_increase_pct` و`days_since_usage` و`failed_payment_count`. هذه الصفحة هي أهم صفحة لإثبات أن النموذج قابل للتفسير.

**Merchant Overview** يجب أن تعرض إجمالي المدفوعات، عدد العملاء، عدد الاشتراكات عالية الخطورة، ومتوسط نسبة الزيادة السعرية لكل تاجر.

## تنبيه منهجي

`estimated_leak_amount` ليس مبلغًا محاسبيًا مؤكدًا. في النموذج الأولي تم استخدام 25% من إجمالي المدفوعات للعميل عالي الخطورة كـ proxy قابل للشرح. في النسخة النهائية يجب استبداله بقيمة الاشتراكات التي تحقق قاعدة محددة مثل `UNUSED_SUBSCRIPTION` أو فرق السعر بين السعر الحالي والأساسي، مع إضافة بيانات الاستخدام الفعلية.
