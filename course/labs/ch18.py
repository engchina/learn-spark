# %% 旧形式と新形式を用意する
old = orders.select("id","shop")
new = spark.createDataFrame([("mail","Ueno",107)], ["delivery","shop","id"])
print("old", old.columns)
print("new", new.columns)

# %% 列名で合わせる
combined = old.unionByName(new, allowMissingColumns=True)
combined.orderBy("id").show()

# %% 新形式の到着件数を照合する
combined.agg(F.count("*").alias("all_rows"), F.count("delivery").alias("known")).show()
