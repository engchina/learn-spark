from pyspark import pipelines as dp

dp.create_streaming_table("ledger", format="iceberg")
dp.create_auto_cdc_flow(
    target="ledger", source="changes", keys=["shop", "id"],
    sequence_by="rev", apply_as_deletes="op = 'VOID'",
    column_list=["id", "shop", "qty", "price", "rev"],
    stored_as_scd_type=2,
)
