# %% テキストを一列の表として読む
lines = spark.read.text("data/spark-4.3.0/README.md")
print(lines.columns)
print(lines.first())

# %% 行数を数え、条件に合う行を選ぶ
mentions = lines.filter(F.col("value").contains("Spark"))
print("all lines", lines.count())
print("matching lines", mentions.count())

# %% 大文字と小文字の違いを試す
print("lowercase spark", lines.filter(F.col("value").contains("spark")).count())
