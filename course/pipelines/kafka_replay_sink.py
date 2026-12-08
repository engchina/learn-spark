"""配送用パイプライン。再送ファイルにも同じ業務キーを使う。"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

dp.create_sink(name="outgoing", format="kafka", options={
    "kafka.bootstrap.servers": spark.conf.get("book.bootstrap"),
    "topic": "bookshop-orders",
})


@dp.append_flow(target="outgoing")
def send_orders():
    return spark.readStream.table("changes").select(
        F.lit(0).alias("partition"),
        F.col("id").cast("string").alias("key"),
        F.to_json(F.struct("id", "shop", "qty", "price", "rev", "op")).alias("value"),
    )
