numbers.filter("id % 2 = 1").selectExpr("id * 10 AS value").orderBy("value").show()
