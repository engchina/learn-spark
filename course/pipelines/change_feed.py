"""入力ファイルの列型を固定し、章のデータフローから読めるようにする。"""
from pyspark import pipelines as dp

SCHEMA = ("id INT, day DATE, shop STRING, book STRING, qty INT, price INT, "
          "rev INT, op STRING, line INT, tick INT")


def read_feed(folder):
    return spark.readStream.schema(SCHEMA).json(spark.conf.get("book.inbox") + "/" + folder)


@dp.temporary_view
def changes():
    return read_feed("changes")


@dp.temporary_view
def kanda_feed():
    return read_feed("Kanda")


@dp.temporary_view
def ueno_feed():
    return read_feed("Ueno")
