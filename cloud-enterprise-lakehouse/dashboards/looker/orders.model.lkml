connection: "REPLACE_BIGQUERY_CONNECTION"
include: "/orders.view.lkml"

explore: orders {
  label: "Booked Sales"
  sql_always_where: NOT ${orders.is_cancelled} ;;
}
