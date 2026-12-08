keys.repartition(2,"code").groupBy("code").count().orderBy("code").show()
