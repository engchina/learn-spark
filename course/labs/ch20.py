# %% 日報の中身を作る
daily = orders.groupBy("shop").agg(F.sum(F.col("qty") * F.col("price")).alias("yen"))
daily.orderBy("shop").show()

# %% 見出し付きで保存する
dest = work / "report"
daily.coalesce(1).sortWithinPartitions("shop").write.csv(str(dest), header=True)
parts = sorted(dest.glob("part-*.csv"))
print("part files", len(parts))

# %% 受け取る側から内容を確かめる
print(parts[0].read_text().strip())
