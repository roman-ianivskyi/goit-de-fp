import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

TABLES = ["athlete_bio", "athlete_event_results"]


def clean_text(text):
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


clean_text_udf = udf(clean_text, StringType())


def process_bronze_to_silver() -> None:
    spark = (
        SparkSession.builder
        .appName("BronzeToSilver")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        for table in TABLES:
            bronze_path = f"bronze/{table}"
            silver_path = f"silver/{table}"

            df = spark.read.parquet(bronze_path)

            for field in df.schema.fields:
                if isinstance(field.dataType, StringType):
                    col_name = field.name
                    df = df.withColumn(col_name, clean_text_udf(df[col_name]))

            df_cleaned = df.dropDuplicates()

            df_cleaned.write.mode("overwrite").parquet(silver_path)
            df_cleaned.show(5, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    process_bronze_to_silver()