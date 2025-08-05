from pyspark.sql.functions import *
from pyspark.sql.types import *
import delta

@dlt.view (
    name = "bronze_view"
)
def bronze_view():
    df = spark.readStream.format("delta")\
            .load("/Volumes/bitcoin/bitcoin_monitor/data/bronze_layer/data/")
    df = df.withColumn("price",col("price").cast(DoubleType()))\
        .withColumn("timestamp",col("timestamp").cast(TimestampType()))\
        .drop("_rescued_data")
    return df

dlt.create_streaming_table("silver_table")
dlt.create_auto_cdc_flow(
        target = "silver_table",
        source = "bronze_view",
        keys = ["timestamp"],
        sequence_by = col("timestamp")
)


@dlt.view (
    name = "silver_view"
)
def silver_view():
    df = spark.readStream.table("silver_table")
    df = df.withWatermark("timestamp", "30 minutes")
    df = df.groupBy(
            window(col("timestamp"), "30 minutes"),     
    ).agg(
        avg(col("price")).alias("AvgPrice"),
        max(col("price")).alias("MaxPrice"),
        min(col("price")).alias("MinPrice"),
    ).select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "AvgPrice",
        "MaxPrice",
        "MinPrice"
    )
    return df

dlt.create_streaming_table("gold_table")

dlt.create_auto_cdc_flow(
        target = "gold_table",
        source = "silver_view",
        keys = ["window_start"],
        sequence_by = col("window_start")
)