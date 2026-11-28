import os

from pyspark.sql import functions as F

from common import create_spark


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "db.public.accounts",
)

CHECKPOINT = os.getenv(
    "BRONZE_CHECKPOINT",
    "/opt/spark/checkpoints/bronze",
)

BRONZE_TABLE = "lakekeeper.bronze.accounts_cdc"


def main():
    spark = create_spark("Bronze CDC Ingestion")

    # Создаем namespace и таблицу до запуска streaming query.
    spark.sql("""
        CREATE NAMESPACE IF NOT EXISTS lakekeeper.bronze
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
            topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingest_ts TIMESTAMP,
            kafka_key STRING,
            raw_value STRING
        )
        USING iceberg
    """)

    # Читаем CDC-события из Kafka.
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
    )

    # Tombstone-сообщения Debezium имеют null value.
    # Само событие удаления при этом не теряется:
    # оно содержит op = "d" и before.
    bronze_stream = (
        kafka_stream
        .filter(F.col("value").isNotNull())
        .select(
            F.col("topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingest_ts"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_value"),
        )
    )

    query = (
        bronze_stream.writeStream
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="5 seconds")
        .toTable(BRONZE_TABLE)
    )

    print(f"Started Kafka -> Bronze: {BRONZE_TABLE}")

    query.awaitTermination()


if __name__ == "__main__":
    main()
