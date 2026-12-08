# %% 受信件数と異なる行数を比べる
events = spark.createDataFrame([(101,1,2),(101,1,2),(101,2,4),(102,1,1)],
                               ["id","rev","qty"])
print("received", events.count(), "distinct", events.distinct().count())

# %% 最新版に順位を付ける
window = Window.partitionBy("id").orderBy(F.desc("rev"))
ranked = events.distinct().withColumn("pos", F.row_number().over(window))
ranked.orderBy("id", "pos").show()

# %% 一注文一行にそろえる
ranked.filter("pos = 1").select("id", "rev", "qty").orderBy("id").show()
