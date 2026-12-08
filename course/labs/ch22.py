# %% 四分割した連番を作る
nums = spark.range(0, 12, numPartitions=4)
print("partitions", nums.rdd.getNumPartitions())

# %% 各分割の大きさを確かめる
layout = nums.select(F.spark_partition_id().alias("part"))
layout.groupBy("part").count().orderBy("part").show()

# %% 二分割にまとめる
smaller = nums.coalesce(2)
print("partitions", smaller.rdd.getNumPartitions(), "rows", smaller.count())
