# %% 冊数が不明な行を作る
pending = orders.withColumn("qty", F.when(F.col("id") != 102, F.col("qty")))
pending.select("id", "qty").orderBy("id").show()

# %% 全行と入力済みの行を数える
pending.agg(F.count("*").alias("all_rows"),
            F.count("qty").alias("known")).show()

# %% 確認依頼を出す相手を探す
pending.filter(F.col("qty").isNull()).select("id", "shop").show()
