either = F.col("value").contains("a") | F.col("value").contains("b")
print("either", text.filter(either).count())
