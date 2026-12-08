# %% 保存を予約し、計算を実行する
sales = orders.selectExpr("shop", "book", "qty * price AS yen").cache()
print("rows", sales.count(), "cached", sales.is_cached)

# %% 同じ表から二種類の報告を作る
sales.groupBy("shop").sum("yen").orderBy("shop").show()
sales.groupBy("book").sum("yen").orderBy("book").show()

# %% キャッシュを解放する
sales.unpersist(blocking=True)
print("cached", sales.is_cached, "rows", sales.count())
