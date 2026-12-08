from pyspark import pipelines as dp

@dp.table
def billed():
    fee = int(spark.conf.get("book.fee"))
    return spark.readStream.table("changes").selectExpr(
        "id", f"qty * price + {fee} AS yen"
    )

@dp.table
def counter():
    return spark.readStream.table("changes").select("id", "qty")
