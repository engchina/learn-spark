# %% 動いている環境を調べる
import platform
print(platform.release())
print("Python", platform.python_version())

# %% Spark の起動を確認する
print("Spark", spark.version)
print("master", spark.sparkContext.master)

# %% 動作確認の計算を一つ実行する
spark.sql("SELECT 1200 * 2 AS yen").show()
