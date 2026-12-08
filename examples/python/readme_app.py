"""指定したテキストから a、b を含む行数を求める。"""
import argparse
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("ReadmeLines").getOrCreate()
    try:
        lines = spark.read.text(args.path).cache()
        for letter in ("a", "b"):
            print(letter, lines.filter(F.col("value").contains(letter)).count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
