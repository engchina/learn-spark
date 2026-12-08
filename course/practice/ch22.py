one = nums.coalesce(1)
print("partitions", one.rdd.getNumPartitions(), "rows", one.count())
