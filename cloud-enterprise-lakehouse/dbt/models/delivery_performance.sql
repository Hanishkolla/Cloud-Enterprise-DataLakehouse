select carrier, count(*) as delivered_shipments,
       avg(case when is_late then 1.0 else 0.0 end) as late_rate
from {{ source('gold','fact_deliveries') }}
where is_delivered_status and promised_delivery_date is not null and actual_delivery_date is not null
group by carrier
