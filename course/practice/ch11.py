pending.agg(F.avg("qty").alias("known_avg"),
            F.avg(F.coalesce("qty", F.lit(0))).alias("zero_avg")).show()
