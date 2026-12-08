# %% 二つの条件を決める
text = spark.read.text("data/spark-4.3.0/README.md").cache()
print("rows", text.count())

# %% 文字ごとに件数を求める
for letter in ("a", "b"):
    print(letter, text.filter(F.col("value").contains(letter)).count())

# %% 両方に数えた行を確かめる
both = F.col("value").contains("a") & F.col("value").contains("b")
print("both", text.filter(both).count())
text.unpersist(blocking=True)
