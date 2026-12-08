# %% 変換を組み立てる
numbers = spark.range(0, 8)
even = numbers.filter("id % 2 = 0").selectExpr("id * 10 AS value")
print(even.columns)
from urllib.parse import urlsplit
print("UI port", urlsplit(spark.sparkContext.uiWebUrl).port)

# %% 計画を下からたどる
even.explain()

# %% 結果を取り出す
even.orderBy("value").show()
