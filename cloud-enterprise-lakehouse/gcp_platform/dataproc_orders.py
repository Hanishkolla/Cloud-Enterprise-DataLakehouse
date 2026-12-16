"""Portable PySpark daily sales job; run locally or as a Dataproc Serverless batch."""
import argparse
import json
from pyspark.sql import SparkSession, functions as F


def run(source,output,master=None):
    builder=SparkSession.builder.appName('gcp-lakehouse-daily-orders').config('spark.sql.session.timeZone','UTC')
    if master:builder=builder.master(master)
    spark=builder.getOrCreate()
    try:
        orders=spark.read.parquet(source)
        daily=(orders.filter(~F.col('is_cancelled'))
               .groupBy(F.to_date('order_timestamp').alias('day'),'currency')
               .agg(F.count('*').alias('booked_orders'),F.sum('net_amount').alias('booked_revenue')))
        daily.write.mode('errorifexists').parquet(output)
        persisted=spark.read.parquet(output)
        totals=[{'currency':r.currency,'orders':r.orders,'revenue':str(r.revenue)} for r in persisted.groupBy('currency').agg(F.sum('booked_orders').alias('orders'),F.sum('booked_revenue').alias('revenue')).collect()]
        print(json.dumps({'groups':persisted.count(),'booked_summary':totals,'output':output},indent=2))
    finally:
        spark.stop()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source',required=True);p.add_argument('--output',required=True)
    p.add_argument('--master',help='Use local[2] locally; omit on Dataproc')
    a=p.parse_args()
    run(a.source,a.output,a.master)
