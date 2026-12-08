from pyspark import pipelines as dp
from pyspark.sql import functions as F

dp.create_sink(name="dispatch", format="kafka", options={
    "kafka.bootstrap.servers": spark.conf.get("book.bootstrap"),
    "topic": "bookshop-orders",
})

@dp.append_flow(target="dispatch")
def publish_orders():
    return spark.readStream.table("changes").select(
        F.when(F.col("shop") == "Kanda", 0).otherwise(1).alias("partition"),
        F.col("id").cast("string").alias("key"),
        F.to_json(F.struct("shop", "qty", "price", "rev")).alias("value"),
    )
