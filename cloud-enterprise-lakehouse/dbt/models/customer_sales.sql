select customer_key, currency, count(*) as order_count,
       sum(net_amount) as booked_revenue,
       min(order_timestamp) as first_order, max(order_timestamp) as last_order
from {{ source('gold','fact_orders') }}
where not is_cancelled and customer_key <> -1
group by 1,2
