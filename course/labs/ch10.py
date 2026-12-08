# %% 注文を Parquet に書き出す
dest = str(work / "orders.parquet")
orders.write.parquet(dest)
saved = spark.read.parquet(dest)
print("rows", saved.count())

# %% 保存後の型を調べる
print("day", saved.schema["day"].dataType.simpleString())
print("qty", saved.schema["qty"].dataType.simpleString())

# %% 保存した表から上野店を読む
saved.filter("shop = 'Ueno'").select("id").orderBy("id").show()
