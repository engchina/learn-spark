# %% 読み返す範囲を決める
lines = spark.read.text("data/spark-4.3.0/README.md")
selected = lines.filter(F.col("value").contains("Spark")).cache()
print("cache requested", selected.is_cached)

# %% 同じ件数を二度求める
print("first", selected.count())
print("second", selected.count())

# %% 保持した結果を解放する
selected.unpersist(blocking=True)
print("cache requested", selected.is_cached)
