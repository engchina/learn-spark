# %% 一時ビューを登録する
orders.createOrReplaceTempView("slips")
spark.sql("SELECT id, shop FROM slips ORDER BY id LIMIT 2").show()

# %% SQL で店舗別に集計する
by_shop = spark.sql("""
    SELECT shop, sum(qty * price) AS yen
    FROM slips GROUP BY shop ORDER BY shop
""")
by_shop.show()

# %% 問い合わせの結果に条件を足す
by_shop.filter("yen >= 5000").show()
