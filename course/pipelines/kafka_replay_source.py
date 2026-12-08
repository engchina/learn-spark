"""受信側は配送フォルダーを参照せず、Kafka のメッセージを復号する。"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

SCHEMA = "id INT, shop STRING, qty INT, price INT, rev INT, op STRING"


@dp.temporary_view
def changes():
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", spark.conf.get("book.bootstrap"))
                .option("subscribe", "bookshop-orders")
                .option("startingOffsets", "earliest").load())
    return messages.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")).select("m.*")
