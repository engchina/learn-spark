orders.filter("day = DATE '2026-04-02'").selectExpr("sum(qty) AS books",
    "sum(qty * price) AS yen").show()
