from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view
def lines():
    return spark.table("orders").select(
        "id", "book", (F.col("qty") * F.col("price")).alias("yen")
    )
