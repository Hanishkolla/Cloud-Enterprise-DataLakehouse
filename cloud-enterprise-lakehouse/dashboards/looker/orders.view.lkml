view: orders {
  sql_table_name: `YOUR_PROJECT.YOUR_DATASET.fact_orders` ;;
  dimension: order_id { primary_key: yes type: string sql: ${TABLE}.order_id ;; }
  dimension_group: order_created {
    type: time
    timeframes: [date, week, month, year]
    convert_tz: no
    sql: ${TABLE}.order_timestamp ;;
  }
  dimension: currency { type: string sql: ${TABLE}.currency ;; }
  dimension: is_cancelled { type: yesno sql: ${TABLE}.is_cancelled ;; }
  dimension: net_amount { type: number sql: ${TABLE}.net_amount ;; }
  measure: booked_orders { type: count }
  measure: booked_revenue { type: sum sql: ${net_amount} ;; }
  # Always group or filter by currency; do not display an ungrouped multi-currency sum.
}
