from pyspark import pipelines as dp

SCHEMA = "id INT, day DATE, shop STRING, book STRING, qty INT, price INT"

def read_shop(shop):
    return (spark.readStream.schema(SCHEMA).option("header", True)
            .csv(spark.conf.get("book.inbox") + "/" + shop))

@dp.table
def merged():
    return read_shop("Kanda").unionByName(read_shop("Ueno"))
