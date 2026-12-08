combined.select(F.coalesce("delivery",F.lit("unknown")).alias("method")).groupBy(
    "method").count().orderBy("method").show()
