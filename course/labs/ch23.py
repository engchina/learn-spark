# %% 商品に見立てた三種類のキーを作る
keys = spark.range(12, numPartitions=2).selectExpr("id", "id % 3 AS code")
keys.groupBy("code").count().orderBy("code").show()

# %% キーで再分割する
moved = keys.repartition(4, "code")
where = moved.select("code", F.spark_partition_id().alias("part"))
where.distinct().orderBy("code").show()

# %% 一つのキーの行き先を検算する
where.groupBy("code").agg(F.countDistinct("part").alias("destinations")).orderBy("code").show()
