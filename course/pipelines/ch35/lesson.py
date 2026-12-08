from pyspark import pipelines as dp

def register_shop(shop_name):
    @dp.materialized_view(name="sales_" + shop_name.lower())
    def shop_sales():
        return (spark.table("orders").where(f"shop = '{shop_name}'")
                .selectExpr("id", "qty * price AS yen"))

for shop_name in ["Kanda", "Ueno"]:
    register_shop(shop_name)
