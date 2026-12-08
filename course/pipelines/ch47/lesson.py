from pyspark import pipelines as dp

dp.create_sink(
    name="dispatch", format="json",
    options={"path": spark.conf.get("book.outbox")},
)

@dp.append_flow(target="dispatch")
def ship_receipts():
    return spark.readStream.table("changes").selectExpr(
        "id", "shop", "qty * price AS yen"
    )
