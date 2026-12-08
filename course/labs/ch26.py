# %% 偏りを件数で見る
busy = spark.range(30).selectExpr("id", "if(id < 27,'Kanda','Ueno') AS shop")
busy.groupBy("shop").count().orderBy("shop").show()

# %% 店舗の中をさらに分ける
partial = busy.withColumn("bucket", F.col("id") % 3).groupBy("shop","bucket").count()
partial.orderBy("shop","bucket").show()

# %% 補助キーを外してまとめる
partial.groupBy("shop").agg(F.sum("count").alias("rows")).orderBy("shop").show()
