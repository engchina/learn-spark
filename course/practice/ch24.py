bad = books.unionByName(books.filter("book = 'A'"))
print("before", orders.count(), "after", orders.join(F.broadcast(bad), "book").count())
