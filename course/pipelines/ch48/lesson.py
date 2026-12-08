from pyspark import pipelines as dp

dp.create_sink(
    name="labels", format="text",
    options={"path": spark.conf.get("book.outbox")},
)

@dp.append_flow(target="labels")
def print_labels():
    return spark.readStream.table("changes").selectExpr(
        "concat_ws('|', shop, cast(id AS STRING), book, cast(qty AS STRING)) AS value"
    )
