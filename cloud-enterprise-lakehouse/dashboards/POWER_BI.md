# Power BI report build guide
Execute reporting.sql in PostgreSQL after warehouse.load. Connect Power BI Desktop to PostgreSQL, import the five bi views. Create five report pages, using a single-select currency slicer wherever money is shown; never sum mixed currencies. Views have different grains; do not join facts directly.

| Page | Visuals | Fields |
|---|---|---|
| Executive | Cards | executive: orders, booked_revenue, estimated_profit, average_order_value |
| Sales | Line and bar | sales: day, booked_revenue, product_key |
| Customers | Histogram and table | customers: orders, customer_key, booked_revenue |
| Operations | Bar and cards | operations: carrier, delivered, late |
| Observability | Table | observability: dataset, records, last_loaded |

DAX measures (use corresponding imported table names):
```
Booked Revenue = IF(HASONEVALUE(sales[currency]), SUM(sales[booked_revenue]), BLANK())
Order Count = SUM(sales[orders])
Late Rate = DIVIDE(SUM(operations[late]), SUM(operations[delivered]))
Repeat Customers = CALCULATE(DISTINCTCOUNT(customers[customer_key]), customers[orders] > 1)
Customer Count = DISTINCTCOUNT(customers[customer_key])
Repeat Customer Share = DIVIDE([Repeat Customers], [Customer Count])
```
Repeat customer share is not cohort retention. Revenue is booked, not recognized or refund-adjusted. Observability is snapshot freshness, not job success rate. Import monitoring JSONL and quality history separately for job and rule visuals. Save as PBIX in Desktop; no native PBIX is supplied or verified here. Validate totals against source SQL before publishing.

## Verified example data (16 December 2026)
The five reporting views were queried from a real PostgreSQL 16 server and exported to [CSV](../docs/evidence/power-bi-csv/). In Power BI Desktop, choose Get Data → Text/CSV for each file, set currency to Text, dates to Date, count fields to Whole Number and money fields to Fixed Decimal Number. Use the original DAX and page instructions above. For the bundled sample, Executive must show 9,502 booked orders, INR 923,925,383.24 booked revenue, INR 216,135,245.42 estimated profit, and INR 97,234.83 average order value (rounded). The SQL acceptance suite passed; use these expected totals to check the Desktop report. Save the resulting PBIX locally. No Desktop/PBIX rendering was performed here.
