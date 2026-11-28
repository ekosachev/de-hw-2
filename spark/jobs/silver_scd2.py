import json
import os

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    BooleanType,
    TimestampType,
)

from common import create_spark


BRONZE_TABLE = "lakekeeper.bronze.accounts_cdc"
SILVER_TABLE = "lakekeeper.silver.accounts_history"

CHECKPOINT = os.getenv(
    "SILVER_CHECKPOINT",
    "/opt/spark/checkpoints/silver",
)


# Схема операций, которые будут применены одним MERGE.
OPERATIONS_SCHEMA = StructType([
    StructField("action", StringType(), False),
    StructField("target_version_id", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("last_source_offset", LongType(), True),

    StructField("version_id", StringType(), True),
    StructField("account_id", LongType(), True),
    StructField("owner", StringType(), True),
    StructField("status", StringType(), True),
    StructField("valid_from", TimestampType(), True),
    StructField("valid_to", TimestampType(), True),
    StructField("is_current", BooleanType(), True),
    StructField("is_deleted", BooleanType(), True),
    StructField("source_topic", StringType(), True),
    StructField("source_partition", IntegerType(), True),
    StructField("source_offset", LongType(), True),
    StructField("source_lsn", StringType(), True),
])


def parse_timestamp(event, kafka_timestamp):
    """
    Берем время события из source.ts_ms.
    Если его нет, используем верхнеуровневый ts_ms,
    затем timestamp Kafka.
    """
    source = event.get("source") or {}

    timestamp_ms = (
        source.get("ts_ms")
        or event.get("ts_ms")
    )

    if timestamp_ms is not None:
        return datetime.fromtimestamp(
            int(timestamp_ms) / 1000,
            tz=timezone.utc,
        ).replace(tzinfo=None)

    return kafka_timestamp.replace(tzinfo=None)


def parse_event(row):
    """
    Преобразует строку Bronze в нормализованное CDC-событие.
    """

    event = json.loads(row.raw_value)

    # На случай, если JSON содержит schema + payload.
    event = event.get("payload", event)

    op = event.get("op")

    if op not in ("c", "u", "d", "r"):
        raise ValueError(f"Unsupported Debezium operation: {op}")

    source = event.get("source") or {}

    before = event.get("before")
    after = event.get("after")

    deleted = op == "d"
    data = before if deleted else after

    if data is None:
        raise ValueError(
            f"CDC event has no row data: op={op}"
        )

    account_id = int(data["account_id"])

    return {
        "topic": row.topic,
        "partition": int(row.kafka_partition),
        "offset": int(row.kafka_offset),

        "account_id": account_id,
        "owner": data.get("owner"),
        "status": data.get("status"),

        "is_deleted": deleted,

        "event_ts": parse_timestamp(
            event,
            row.kafka_timestamp,
        ),

        "source_lsn": (
            str(source["lsn"])
            if source.get("lsn") is not None
            else None
        ),
    }


def make_version(event):
    """
    Создает новую версию записи.
    """

    version_id = (
        f"{event['topic']}:"
        f"{event['partition']}:"
        f"{event['offset']}"
    )

    return {
        "version_id": version_id,

        "account_id": event["account_id"],
        "owner": event["owner"],
        "status": event["status"],

        "valid_from": event["event_ts"],
        "valid_to": None,

        "is_current": True,
        "is_deleted": event["is_deleted"],

        "source_topic": event["topic"],
        "source_partition": event["partition"],
        "source_offset": event["offset"],
        "source_lsn": event["source_lsn"],

        "last_source_offset": event["offset"],

        "_is_new": True,
    }


def same_state(current, event):
    return (
        current["owner"] == event["owner"]
        and current["status"] == event["status"]
        and current["is_deleted"] == event["is_deleted"]
    )


def process_batch(batch_df, batch_id, spark):
    """
    Обрабатывает один микробатч Bronze.

    В учебной реализации события собираются на driver,
    поскольку объем данных небольшой.
    """

    rows = (
        batch_df
        .dropDuplicates([
            "topic",
            "kafka_partition",
            "kafka_offset",
        ])
        .orderBy(
            "topic",
            "kafka_partition",
            "kafka_offset",
        )
        .collect()
    )

    if not rows:
        return

    events = [parse_event(row) for row in rows]

    account_ids = list({
        event["account_id"]
        for event in events
    })

    # Загружаем текущие версии только затронутых аккаунтов.
    current_rows = (
        spark.table(SILVER_TABLE)
        .filter(
            (F.col("is_current") == True)
            & F.col("account_id").isin(account_ids)
        )
        .collect()
    )

    current_by_id = {}

    for row in current_rows:
        account_id = row.account_id

        if account_id in current_by_id:
            raise RuntimeError(
                f"Multiple current versions for account {account_id}"
            )

        current_by_id[account_id] = row.asDict()

    # Операции над уже существующими версиями.
    close_ops = {}
    meta_ops = {}

    # Новые версии, которые будут вставлены.
    new_versions = []

    # Последовательно проигрываем события.
    for event in events:
        account_id = event["account_id"]
        current = current_by_id.get(account_id)

        # При фиксированной схеме partitioning все события
        # одной записи должны приходить из одной partition.
        if current is not None:
            if (
                current["source_topic"] != event["topic"]
                or current["source_partition"] != event["partition"]
            ):
                raise RuntimeError(
                    f"Kafka partition changed for account {account_id}. "
                    "Repartitioning requires explicit ordering logic."
                )

            # Повторная доставка или уже обработанное событие.
            if event["offset"] <= current["last_source_offset"]:
                continue

        # Если состояние не поменялось, новую SCD2-версию
        # создавать не нужно. Но offset всё равно обновляем,
        # чтобы повторно не обработать это событие.
        if current is not None and same_state(current, event):

            if current.get("_is_new"):
                current["last_source_offset"] = event["offset"]

            else:
                meta_ops[current["version_id"]] = {
                    "action": "META",
                    "target_version_id": current["version_id"],
                    "event_ts": None,
                    "last_source_offset": event["offset"],
                }

            continue

        # Закрываем предыдущую версию.
        if current is not None:

            if current.get("_is_new"):
                # Эта версия еще не записана в Iceberg.
                # Поэтому просто задаем ей valid_to до INSERT.
                current["valid_to"] = event["event_ts"]
                current["is_current"] = False
                current["last_source_offset"] = event["offset"]

            else:
                version_id = current["version_id"]

                # META больше не нужна: версия закрывается.
                meta_ops.pop(version_id, None)

                close_ops[version_id] = {
                    "action": "CLOSE",
                    "target_version_id": version_id,
                    "event_ts": event["event_ts"],
                    "last_source_offset": event["offset"],
                }

        # Создаем новую версию.
        new_version = make_version(event)

        new_versions.append(new_version)
        current_by_id[account_id] = new_version

    # Формируем единый набор операций для MERGE.
    operations = []

    operations.extend(close_ops.values())
    operations.extend(meta_ops.values())

    for version in new_versions:
        version = {
            key: value
            for key, value in version.items()
            if not key.startswith("_")
        }

        operations.append({
            "action": "INSERT",
            "target_version_id": None,
            "event_ts": None,
            "last_source_offset": None,
            **version,
        })

    if not operations:
        print(f"Batch {batch_id}: nothing to apply")
        return

    operations_df = spark.createDataFrame(
        operations,
        schema=OPERATIONS_SCHEMA,
    )

    operations_df.createOrReplaceTempView("scd2_operations")

    # Закрываем старые версии, обновляем offset для неизменившихся
    # записей и вставляем новые версии.
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING scd2_operations AS source

        ON target.version_id = source.target_version_id

        WHEN MATCHED AND source.action = 'CLOSE'
        THEN UPDATE SET
            target.valid_to = source.event_ts,
            target.is_current = false,
            target.last_source_offset = source.last_source_offset

        WHEN MATCHED AND source.action = 'META'
        THEN UPDATE SET
            target.last_source_offset = source.last_source_offset

        WHEN NOT MATCHED AND source.action = 'INSERT'
        THEN INSERT (
            version_id,
            account_id,
            owner,
            status,
            valid_from,
            valid_to,
            is_current,
            is_deleted,
            source_topic,
            source_partition,
            source_offset,
            source_lsn,
            last_source_offset
        )
        VALUES (
            source.version_id,
            source.account_id,
            source.owner,
            source.status,
            source.valid_from,
            source.valid_to,
            source.is_current,
            source.is_deleted,
            source.source_topic,
            source.source_partition,
            source.source_offset,
            source.source_lsn,
            source.last_source_offset
        )
    """)

    print(
        f"Batch {batch_id}: "
        f"{len(events)} events, "
        f"{len(new_versions)} new versions, "
        f"{len(close_ops)} closed versions"
    )


def main():
    spark = create_spark("Silver SCD2")

    spark.sql("""
        CREATE NAMESPACE IF NOT EXISTS lakekeeper.silver
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
            version_id STRING,
            account_id BIGINT,
            owner STRING,
            status STRING,

            valid_from TIMESTAMP,
            valid_to TIMESTAMP,

            is_current BOOLEAN,
            is_deleted BOOLEAN,

            source_topic STRING,
            source_partition INT,
            source_offset BIGINT,
            source_lsn STRING,

            last_source_offset BIGINT
        )
        USING iceberg
    """)

    bronze_stream = (
        spark.readStream
        .format("iceberg")
        .load(BRONZE_TABLE)
    )

    query = (
        bronze_stream.writeStream
        .foreachBatch(
            lambda batch_df, batch_id:
                process_batch(batch_df, batch_id, spark)
        )
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="5 seconds")
        .start()
    )

    print(f"Started Bronze -> Silver: {SILVER_TABLE}")

    query.awaitTermination()


if __name__ == "__main__":
    main()
