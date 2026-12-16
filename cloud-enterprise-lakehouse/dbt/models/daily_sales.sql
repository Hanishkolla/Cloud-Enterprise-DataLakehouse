select cast(order_timestamp at time zone 'UTC' as date) as order_day, currency,
       count(*) as order_count, sum(net_amount) as booked_revenue,
       sum(est_gross_profit) as estimated_gross_profit
from {{ source('gold','fact_orders') }}
where not is_cancelled
group by 1,2
