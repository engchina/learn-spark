shop_total = by_shop.select(F.sum("sum(yen)")).first()[0]
book_total = by_book.select(F.sum("sum(yen)")).first()[0]
print("shop", shop_total, "book", book_total, "difference", shop_total - book_total)
