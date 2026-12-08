# %% 比較する二つの一覧を作る
original = orders.select("id","qty")
copy = original.filter("id != 104")
print("original", original.count(), "copy", copy.count())

# %% 原本にだけある行を調べる
original.exceptAll(copy).show()

# %% 逆向きの差も確かめる
print("extra rows", copy.exceptAll(original).count())
