from pyspark import pipelines as dp

SCHEMA = "id INT, day DATE, shop STRING, book STRING, qty INT, price INT"

@dp.temporary_view
def orders():
    return (spark.read.schema(SCHEMA).option("header", True)
            .csv(spark.conf.get("book.orders")))
