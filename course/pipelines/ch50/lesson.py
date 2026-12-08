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

dp.create_sink(
    name="dispatch", format="json",
    options={"path": spark.conf.get("book.outbox")},
)

@dp.append_flow(target="dispatch")
def export_bills():
    return spark.readStream.table("changes").select("id", "qty")
