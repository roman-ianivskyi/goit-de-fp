import os
from dotenv import load_dotenv

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    current_timestamp,
    from_json,
    struct,
    to_json,
    expr
)

load_dotenv()

MYSQL_HOST = os.getenv("MYSQL_HOST", "217.61.57.46")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DB = os.getenv("MYSQL_DB", "olympic_dataset")
JDBC_USERNAME = os.getenv("JDBC_USERNAME")
JDBC_PASSWORD = os.getenv("JDBC_PASSWORD")

JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME")
KAFKA_PASSWORD = os.getenv("KAFKA_PASSWORD")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL")
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM")
USER_SUFFIX = "ri"
INPUT_KAFKA_TOPIC = f"athlete_event_results_{USER_SUFFIX}"
OUTPUT_KAFKA_TOPIC = f"athlete_enriched_agg_{USER_SUFFIX}"
OUTPUT_MYSQL_TABLE = f"athlete_enriched_agg_{USER_SUFFIX}"
CHECKPOINT_DIR = f"/tmp/checkpoints/athlete_enriched_agg_{USER_SUFFIX}"

os.environ['PYSPARK_SUBMIT_ARGS'] = (
    f'--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 pyspark-shell'
)
spark = (
    SparkSession.builder
    .appName("AthleteBioEnrichmentStream")
    .config("spark.jars", "mysql-connector-j-8.0.32.jar")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. Зчитати дані фізичних показників атлетів за допомогою Spark з MySQL таблиці olympic_dataset.athlete_bio

bio_raw_df = (
    spark.read.format("jdbc")
    .options(
        url=JDBC_URL,
        driver=JDBC_DRIVER,
        dbtable="athlete_bio",
        user=JDBC_USERNAME,
        password=JDBC_PASSWORD,
    )
    .load()
)

# 2. Відфільтрувати дані, де показники зросту та ваги є порожніми або не є числами. Можна це зробити на будь-якому етапі вашої програми.

bio_clean_df = (
    bio_raw_df.select(
        col("athlete_id"),
        col("sex"),
        expr("try_cast(height AS DOUBLE)").alias("height"),
        expr("try_cast(weight AS DOUBLE)").alias("weight"),
    )
    .filter(col("height").isNotNull() & col("weight").isNotNull())
)

# 3. Зчитати дані з mysql таблиці athlete_event_results і записати в кафка топік athlete_event_results.
events_mysql_df = (
    spark.read.format("jdbc")
    .options(
        url=JDBC_URL,
        driver=JDBC_DRIVER,
        dbtable="athlete_event_results",
        user=JDBC_USERNAME,
        password=JDBC_PASSWORD,
    )
    .load()
)

jaas_config = (
    f'org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{KAFKA_USERNAME}" '
    f'password="{KAFKA_PASSWORD}";'
)

event_schema = events_mysql_df.schema

# Дані з json-формату необхідно перевести в dataframe-формат, де кожне поле json є окремою колонкою.
(
    events_mysql_df.select(
        col("athlete_id").cast("string").alias("key"),
        to_json(struct(*[col(c) for c in events_mysql_df.columns])).alias("value"),
    )
    .write.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("kafka.sasl.mechanism", KAFKA_SASL_MECHANISM)
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("topic", INPUT_KAFKA_TOPIC)
    .save()
)
print(f"Published {events_mysql_df.count()} records to Kafka topic '{INPUT_KAFKA_TOPIC}'.")

# Зчитати дані з результатами змагань з Kafka-топіку athlete_event_results.
kafka_stream_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("kafka.sasl.mechanism", KAFKA_SASL_MECHANISM)
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("subscribe", INPUT_KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

parsed_events_stream = (
    kafka_stream_df.select(
        from_json(col("value").cast("string"), event_schema).alias("data")
    )
    .select("data.*")
)

# 4. Об’єднати дані з результатами змагань з Kafka-топіку з біологічними даними з MySQL таблиці за допомогою ключа athlete_id.
joined_stream = parsed_events_stream.join(bio_clean_df, on="athlete_id", how="inner")

# 5. Знайти середній зріст і вагу атлетів індивідуально для кожного виду спорту, типу медалі або її відсутності,
# статі, країни (country_noc). Додайте також timestamp, коли розрахунки були зроблені.
aggregated_stream = (
    joined_stream.groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        avg("height").alias("avg_height"),
        avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", current_timestamp())
)

# 6. Зробіть стрим даних (за допомогою функції forEachBatch) у:

def foreach_batch_function(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    batch_df.persist()

    try:
        # а) вихідний кафка-топік,

        kafka_df = batch_df.select(
            to_json(struct(*[col(c) for c in batch_df.columns])).alias("value")
        )
        (
            kafka_df.write.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("kafka.sasl.mechanism", KAFKA_SASL_MECHANISM)
            .option("kafka.sasl.jaas.config", jaas_config)
            .option("topic", OUTPUT_KAFKA_TOPIC)
            .save()
        )

        # b) базу даних.
        (
            batch_df.write.format("jdbc")
            .option("url", JDBC_URL)
            .option("driver", JDBC_DRIVER)
            .option("dbtable", OUTPUT_MYSQL_TABLE)
            .option("user", JDBC_USERNAME)
            .option("password", JDBC_PASSWORD)
            .mode("append")
            .save()
        )
        print(f"Batch {batch_id}: wrote {batch_df.count()} rows to Kafka and MySQL.")
    finally:
        batch_df.unpersist()


query = (
    aggregated_stream.writeStream.foreachBatch(foreach_batch_function)
    .outputMode("update")
    .option("checkpointLocation", CHECKPOINT_DIR)
    .start()
)

query.awaitTermination()