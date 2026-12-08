flat.filter("book = 'A'").agg(F.sum("qty").alias("books_a")).show()
