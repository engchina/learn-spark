# %% 文字列に構造を与える
raw = spark.createDataFrame([(201,'[{"book":"A","qty":2},{"book":"B","qty":1}]')],
                            ["id","payload"])
lines = raw.select("id", F.from_json("payload",
    "array<struct<book:string,qty:int>>").alias("items"))
lines.select("id", F.size("items").alias("items")).show()

# %% 配列を行に変える
flat = lines.select("id", F.explode("items").alias("item")).select("id","item.*")
flat.orderBy("book").show()

# %% 伝票数と冊数を数え分ける
flat.agg(F.countDistinct("id").alias("orders"), F.count("*").alias("lines"),
         F.sum("qty").alias("books")).show()
