# %% 店舗別のフォルダーを作る
dest = work / "stores"
orders.write.partitionBy("shop").parquet(str(dest))
print(sorted(p.name for p in dest.glob("shop=*")))

# %% 分割列で対象を絞る
ueno = spark.read.parquet(str(dest)).filter("shop = 'Ueno'")
ueno.createOrReplaceTempView("ueno_slips")
plan = spark.sql("EXPLAIN SELECT * FROM ueno_slips").first()[0]
filters = plan.split("PartitionFilters: ")[1].split("],")[0]
print("store filter", "Ueno" in filters)

# %% 実際の明細を照合する
ueno.select("id","shop").orderBy("id").show()
