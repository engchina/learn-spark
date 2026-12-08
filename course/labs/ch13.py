# %% 書籍コードに名前を付ける
books = spark.createDataFrame([("A", "Atlas"), ("B", "Birds")], ["book", "title"])
books.orderBy("book").show()

# %% 伝票を残して結合する
named = orders.join(books, "book", "left")
named.select("id", "book", "title").orderBy("id").show()

# %% 未登録コードだけを抽出する
orders.join(books, "book", "left_anti").select("book").distinct().show()
