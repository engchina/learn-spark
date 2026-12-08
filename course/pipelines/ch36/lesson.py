from pyspark import pipelines as dp

SCHEMA = "id INT, day DATE, shop STRING, book STRING, qty INT, price INT"

@dp.table
def arrivals():
    return (spark.readStream.schema(SCHEMA).option("header", True)
            .csv(spark.conf.get("book.inbox")))
