# %% 保存を予約し、計算を実行する
sales = orders.selectExpr("shop", "book", "qty * price AS yen").cache()
print("rows", sales.count(), "cached", sales.is_cached)

# %% 同じ表から二種類の報告を作る
by_shop = sales.groupBy("shop").sum("yen")
by_book = sales.groupBy("book").sum("yen")
by_shop.orderBy("shop").show()
by_book.orderBy("book").show()

# %% キャッシュを解放する
sales.unpersist(blocking=True)
print("cached", sales.is_cached, "rows", sales.count())
