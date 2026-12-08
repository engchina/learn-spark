# %% 一つ目のファイルを処理する
inbox = work / "in"
inbox.mkdir()
out = str(work / "out")
def receive():
    rows = spark.readStream.schema("id INT").json(str(inbox))
    q = (rows.writeStream.format("parquet").option("path", out)
         .option("checkpointLocation", str(work / "ck"))
         .trigger(availableNow=True).start())
    q.awaitTermination()
(inbox / "a.json").write_text('{"id":101}\n')
receive()
print("rows", spark.read.parquet(out).count())

# %% 新着を置いて再開する
(inbox / "b.json").write_text('{"id":102}\n')
receive()
spark.read.parquet(out).orderBy("id").show()

# %% 新着がない状態でもう一度起動する
receive()
spark.read.parquet(out).groupBy("id").count().orderBy("id").show()
