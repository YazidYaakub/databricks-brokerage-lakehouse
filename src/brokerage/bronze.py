"""Landing area to Bronze: every record as it landed, one row per line."""

from pyspark.sql import functions as F

from brokerage.lakehouse import Lakehouse


def ingest(lake: Lakehouse, source: str, batch_id: str) -> None:
    """Load the files that have landed since the last call.

    Which files were already read is kept in the stream's checkpoint. On Databricks the reader
    is Auto Loader; elsewhere it is Spark's own file stream. Everything after it is the same.
    """
    reader = lake.spark.readStream
    if lake.auto_loader:
        reader = reader.format("cloudFiles").option("cloudFiles.format", "text")
    else:
        reader = reader.format("text")

    (
        reader.schema("value STRING")
        .option("recursiveFileLookup", "true")
        .load(str(lake.landing(source)))
        .select(
            "value",
            F.col("_metadata.file_path").alias("source_file"),
            F.lit(batch_id).alias("batch_id"),
            F.current_timestamp().alias("loaded_at"),
        )
        .writeStream.format("delta")
        .option("checkpointLocation", str(lake.files / "checkpoints" / source))
        .trigger(availableNow=True)
        .toTable(lake.name(f"bronze.{source}"))
        .awaitTermination()
    )
