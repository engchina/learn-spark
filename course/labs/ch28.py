# %% 受信フォルダーに伝票を置く
inbox = work / "incoming"
inbox.mkdir()
(inbox / "a.json").write_text('{"id":101,"qty":2}\n{"id":102,"qty":1}\n')
stream = spark.readStream.schema("id INT, qty INT").json(str(inbox))
print("streaming", stream.isStreaming)

# %% 到着済みの分を処理する
out = str(work / "out")
query = (stream.writeStream.format("parquet").option("path", out)
         .option("checkpointLocation", str(work / "checkpoint"))
         .trigger(availableNow=True).start())
query.awaitTermination()
print("active", query.isActive)

# %% 出力を静的な表として読む
spark.read.parquet(out).orderBy("id").show()
