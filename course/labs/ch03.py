# %% 一行を単語の配列にする
lines = spark.read.text("data/spark-4.3.0/README.md")
nonempty = lines.filter(F.length(F.trim("value")) > 0)
tokens = nonempty.select(F.split(F.trim("value"), r"\s+").alias("words"))
print(tokens.first().words)

# %% 一行あたりの最大語数を求める
lengths = tokens.select(F.size("words").alias("word_count"))
print(lengths.agg(F.max("word_count").alias("longest")).collect())

# %% 単語を行に展開して集計する
words = tokens.select(F.explode("words").alias("word"))
counts = words.groupBy("word").count()
counts.orderBy(F.desc("count"), "word").limit(5).show()
