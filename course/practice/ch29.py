(inbox / "c.json").write_text('{"id":101}\n')
receive()
spark.read.parquet(out).groupBy("id").count().orderBy("id").show()
