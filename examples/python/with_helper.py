"""--py-files で配ったモジュールを使って行を判定する。"""
import sys
from pyspark.sql import SparkSession, functions as F
from text_rules import has_ascii_digit

spark = SparkSession.builder.appName("ReadmeDigits").getOrCreate()
try:
    lines = spark.read.text(sys.argv[1])
    contains_digit = F.udf(has_ascii_digit, "boolean")
    print("digit lines", lines.filter(contains_digit("value")).count())
finally:
    spark.stop()
