from pyspark import pipelines as dp

dp.create_streaming_table("history")
dp.create_auto_cdc_flow(
    target="history", source="changes", keys=["id"], sequence_by="rev",
    column_list=["id", "shop", "qty", "price"], stored_as_scd_type=2,
)
