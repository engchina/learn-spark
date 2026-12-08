print("received", events.agg(F.sum("qty")).first()[0])
print("latest", ranked.filter("pos = 1").agg(F.sum("qty")).first()[0])
