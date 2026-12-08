from pyspark import pipelines as dp

@dp.table
def receipts():
    return spark.readStream.table("changes").select("id", "shop", "qty", "price")
