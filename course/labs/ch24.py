# %% 配布する表の大きさを調べる
books = spark.createDataFrame([("A","Atlas"),("B","Birds"),("C","Coast")], ["book","title"])
print("master rows", books.count())

# %% 結合方式を確かめる
joined = orders.join(F.broadcast(books), "book")
joined.createOrReplaceTempView("named_slips")
plan = spark.sql("EXPLAIN SELECT * FROM named_slips").first()[0]
print("BroadcastHashJoin", "BroadcastHashJoin" in plan)

# %% 書名別の冊数を照合する
joined.groupBy("title").sum("qty").orderBy("title").show()
