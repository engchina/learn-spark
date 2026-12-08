# %% 売上の大きい順に並べる
values = orders.selectExpr("id", "qty * price AS yen")
ranked = values.orderBy(F.desc("yen"), "id")
ranked.show()

# %% 上位三件に絞る
ranked.limit(3).show()

# %% 同額のときの規則を変える
values.orderBy(F.desc("yen"), F.desc("id")).limit(3).show()
