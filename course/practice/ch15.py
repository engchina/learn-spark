two = Window.orderBy("day").rowsBetween(-1, 0)
daily.select("day", F.sum("yen").over(two).alias("last_two")).orderBy("day").show()
