from pyspark import pipelines as dp

dp.create_streaming_table("ledger")

@dp.append_flow(target="ledger", name="from_kanda")
def kanda():
    return spark.readStream.table("kanda_feed")

@dp.append_flow(target="ledger", name="from_ueno")
def ueno():
    return spark.readStream.table("ueno_feed")
