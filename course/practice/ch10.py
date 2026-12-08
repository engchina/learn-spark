for name, frame in [("csv", orders), ("parquet", saved)]:
    print(name, frame.agg(F.sum("qty")).first()[0])
