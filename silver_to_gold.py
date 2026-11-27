from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp, expr
from pyspark.sql.types import DoubleType, FloatType, IntegerType, StringType


def process_silver_to_gold() -> None:
    spark = (
        SparkSession.builder
        .appName("SilverToGold")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        bio_df = spark.read.parquet("silver/athlete_bio")
        events_df = spark.read.parquet("silver/athlete_event_results")

        for col_name in ["weight", "height"]:
            col_type = bio_df.schema[col_name].dataType
            if isinstance(col_type, StringType):
                bio_df = bio_df.withColumn(col_name, expr(f"try_cast({col_name} AS DOUBLE)"))
            elif not isinstance(col_type, (IntegerType, FloatType, DoubleType)):
                bio_df = bio_df.withColumn(col_name, col(col_name).cast(DoubleType()))

        bio_df = (
            bio_df
            .filter(col("height").isNotNull() & col("weight").isNotNull())
            .drop("country_noc") # duplicated col
        )

        joined_df = events_df.join(bio_df, on="athlete_id", how="inner")

        gold_df = (
            joined_df.groupBy("sport", "medal", "sex", "country_noc")
            .agg(
                avg("weight").alias("avg_weight"),
                avg("height").alias("avg_height"),
            )
            .withColumn("timestamp", current_timestamp())
        )

        gold_df.write.mode("overwrite").parquet("gold/avg_stats")
        print(f"gold/avg_stats size {gold_df.count()}")
        gold_df.show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    process_silver_to_gold()