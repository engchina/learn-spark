print("empty lines", lines.filter(F.col("value") == "").count())
