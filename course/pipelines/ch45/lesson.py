from pyspark import pipelines as dp

dp.create_streaming_table("current_orders")
dp.create_auto_cdc_flow(
    target="current_orders", source="changes",
    keys=["id"], sequence_by="rev",
    apply_as_deletes="op = 'VOID'",
    except_column_list=["op", "line"],
    stored_as_scd_type=1,
)
