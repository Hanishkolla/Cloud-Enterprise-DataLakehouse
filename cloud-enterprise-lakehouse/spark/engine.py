"""Distributed analytics over a pinned Delta snapshot, separate from canonical ETL."""
import argparse, json, time
from pathlib import Path

def transform(orders, products):
    from pyspark.sql import functions as F, Window
    # Broadcast only a projected, explicitly bounded dimension.
    dim = products.select('product_key','product_id')
    if dim.limit(10001).count() <= 10000:
        dim = F.broadcast(dim)
    joined = orders.filter(~F.col('is_cancelled')).join(dim, 'product_key', 'left')
    daily = joined.groupBy('currency', F.to_date('order_timestamp').alias('day')).agg(F.sum('net_amount').alias('revenue'), F.count('*').alias('orders'))
    w = Window.partitionBy('currency').orderBy('day').rowsBetween(-6,0)
    return daily.withColumn('rolling_7_observed_days_revenue', F.sum('revenue').over(w))

def run(lake, output, master):
    from pyspark.sql import SparkSession
    from deltalake import DeltaTable
    spark = SparkSession.builder.master(master).appName('lakehouse-analytics').config('spark.sql.adaptive.enabled','true').config('spark.sql.adaptive.skewJoin.enabled','true').config('spark.sql.session.timeZone','UTC').getOrCreate()
    versions = {}
    def read(name):
        dt = DeltaTable(str(Path(lake)/'gold'/name)); versions[name]=dt.version()
        # Export logical snapshot via Arrow batches, not raw parquet (which includes obsolete files).
        import tempfile
        import pyarrow.parquet as pq
        target = Path(tmp.name)/name; target.mkdir()
        for i,batch in enumerate(dt.to_pyarrow_dataset().scanner(batch_size=50000).to_batches()):
            import pyarrow as pa
            pq.write_table(pa.Table.from_batches([batch]),target/f'{i}.parquet')
        if not list(target.iterdir()):
            pq.write_table(dt.to_pyarrow_table(),target/'empty.parquet')
        return spark.read.parquet(str(target))
    import tempfile
    start=time.perf_counter()
    try:
        with tempfile.TemporaryDirectory() as folder:
            tmp=type('Temp',(),{'name':folder})()
            orders=read('fact_orders'); products=read('dim_products')
            result=transform(orders,products)
            result = result.persist()
            result.explain(); count=result.count()
            result.withColumn('year',__import__('pyspark.sql.functions',fromlist=['year']).year('day')).write.mode('overwrite').partitionBy('year').parquet(output)
            print(json.dumps({'input_rows':orders.count(),'output_rows':count,'seconds':time.perf_counter()-start,'delta_versions':versions,'master':master}))
            result.unpersist()
    finally: spark.stop()
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--lake',default='data/lake'); p.add_argument('--output',default='data/spark_daily'); p.add_argument('--master',default='local[2]'); a=p.parse_args(); run(a.lake,a.output,a.master)
