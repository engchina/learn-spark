from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.temporary_view
def priced():
    return spark.table("orders").selectExpr("shop", "qty * price AS yen")

@dp.materialized_view
def shops():
    return spark.table("priced").groupBy("shop").agg(F.sum("yen").alias("yen"))
