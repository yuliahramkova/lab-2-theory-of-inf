from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = "host.docker.internal:9092"
KAFKA_TOPIC = "iot-events"

EVENTS = "scd.raw.events"
LOG = "scd.raw.events_log"
DLQ = "scd.raw.events_dlq"
MONITOR = "scd.raw.monitor_minute"

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("value", DoubleType(), True),
])

spark = (
    SparkSession.builder
    .appName("iot-streaming-vs-batch")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS scd.raw")

# Уникальные корректные события. Партиции по дням помогают суточным отчётам и MERGE.
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {EVENTS} (
        event_id STRING,
        event_time TIMESTAMP,
        device_id STRING,
        event_type STRING,
        value DOUBLE,
        kafka_topic STRING,
        kafka_partition INT,
        kafka_offset BIGINT,
        kafka_timestamp TIMESTAMP,
        ingested_at TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (days(event_time))
""")

# Журнал каждого сообщения Kafka: основа сверки "пришло = сохранено + дубли + брак".
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {LOG} (
        kafka_topic STRING,
        kafka_partition INT,
        kafka_offset BIGINT,
        kafka_timestamp TIMESTAMP,
        event_id STRING,
        is_valid BOOLEAN,
        ingested_at TIMESTAMP
    ) USING iceberg
""")

# Dead-letter: некорректные сообщения не теряются и не останавливают поток.
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DLQ} (
        kafka_topic STRING,
        kafka_partition INT,
        kafka_offset BIGINT,
        kafka_timestamp TIMESTAMP,
        raw_value STRING,
        reject_reason STRING,
        ingested_at TIMESTAMP
    ) USING iceberg
""")

# Агрегаты живого мониторинга (минутные окна по event time).
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {MONITOR} (
        window_start TIMESTAMP,
        window_end TIMESTAMP,
        device_id STRING,
        event_count BIGINT,
        updated_at TIMESTAMP
    ) USING iceberg
""")

source = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    # failOnDataLoss не отключаем: потеря offsets должна быть видна как ошибка.
    .load()
)

parsed = (
    source
    .select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    .withColumn("event", F.from_json(F.col("raw_value"), EVENT_SCHEMA))
    .select(
        "raw_value",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        (F.col("event").isNull() | (
                F.col("event.event_id").isNull() & F.col("event.event_time").isNull()
                & F.col("event.device_id").isNull() & F.col("event.value").isNull()
        )).alias("is_malformed"),
        F.col("event.event_id").alias("event_id"),
        F.to_timestamp(F.col("event.event_time")).alias("event_time"),
        F.col("event.device_id").alias("device_id"),
        F.col("event.event_type").alias("event_type"),
        F.col("event.value").alias("value"),
    )
    .withColumn("ingested_at", F.current_timestamp())
)

VALID = F.coalesce(
    F.col("event_id").isNotNull()
    & (F.trim(F.col("event_id")) != "")
    & F.col("event_time").isNotNull()
    & F.col("device_id").isNotNull()
    & F.col("value").isNotNull(),
    F.lit(False),
)

REASON = (
    F.when(F.col("raw_value").isNull(), "empty_message")
    .when(F.col("is_malformed"), "malformed_json")
    .when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), "missing_event_id")
    .when(F.col("event_time").isNull(), "bad_or_missing_event_time")
    .when(F.col("device_id").isNull(), "missing_device_id")
    .when(F.col("value").isNull(), "missing_value")
)

EVENT_COLS = [
    "event_id", "event_time", "device_id", "event_type", "value",
    "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "ingested_at",
]


def merge_events(s, incoming):
    # event_time одного event_id не меняется (контракт данных), поэтому диапазон
    # event_time безопасно добавлять в условие: Iceberg читает только нужные партиции.
    bounds = incoming.agg(
        F.date_format(F.min("event_time") - F.expr("INTERVAL 1 SECOND"), "yyyy-MM-dd HH:mm:ss").alias("lo"),
        F.date_format(F.max("event_time") + F.expr("INTERVAL 1 SECOND"), "yyyy-MM-dd HH:mm:ss").alias("hi"),
    ).first()
    if bounds["lo"] is None:
        return
    incoming.select(*EVENT_COLS).createOrReplaceTempView("incoming_events")
    s.sql(f"""
        MERGE INTO {EVENTS} AS t
        USING incoming_events AS s
        ON t.event_id = s.event_id
           AND t.event_time >= TIMESTAMP '{bounds["lo"]}'
           AND t.event_time <= TIMESTAMP '{bounds["hi"]}'
        WHEN NOT MATCHED THEN INSERT *
    """)


def process_events(batch_df, batch_id):
    s = batch_df.sparkSession
    batch_df.persist()  # батч используется несколько раз: не читаем Kafka повторно
    try:
        flagged = (
            batch_df
            .withColumn("is_valid", VALID)
            .withColumn("reject_reason", REASON)
        )

        # 1) Уникальные события: первая копия event_id по (partition, offset).
        w = Window.partitionBy("event_id").orderBy("kafka_partition", "kafka_offset")
        incoming = (
            flagged.filter(F.col("is_valid"))
            .withColumn("rn", F.row_number().over(w))
            .filter(F.col("rn") == 1)
            .drop("rn")
        )
        merge_events(s, incoming)

        # 2) Брак -> DLQ (идемпотентно по topic/partition/offset).
        invalid = flagged.filter(~F.col("is_valid"))
        if not invalid.isEmpty():
            invalid.select(
                "kafka_topic", "kafka_partition", "kafka_offset",
                "kafka_timestamp", "raw_value", "reject_reason", "ingested_at",
            ).createOrReplaceTempView("incoming_dlq")
            s.sql(f"""
                MERGE INTO {DLQ} AS t
                USING incoming_dlq AS s
                ON t.kafka_topic = s.kafka_topic
                   AND t.kafka_partition = s.kafka_partition
                   AND t.kafka_offset = s.kafka_offset
                WHEN NOT MATCHED THEN INSERT *
            """)

        # 3) Журнал всех сообщений - последним: строка в журнале означает,
        #    что события и DLQ этого сообщения уже записаны.
        flagged.select(
            "kafka_topic", "kafka_partition", "kafka_offset",
            "kafka_timestamp", "event_id", "is_valid", "ingested_at",
        ).createOrReplaceTempView("incoming_log")
        s.sql(f"""
            MERGE INTO {LOG} AS t
            USING incoming_log AS s
            ON t.kafka_topic = s.kafka_topic
               AND t.kafka_partition = s.kafka_partition
               AND t.kafka_offset = s.kafka_offset
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f"[events] batch={batch_id} done", flush=True)
    finally:
        batch_df.unpersist()


def upsert_monitor(batch_df, batch_id):
    s = batch_df.sparkSession
    out = batch_df.select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "device_id",
        F.col("event_count"),
        F.current_timestamp().alias("updated_at"),
    )
    out.persist()
    try:
        out.createOrReplaceTempView("incoming_monitor")
        # Значения абсолютные (не прибавляются): повтор батча идемпотентен.
        s.sql(f"""
            MERGE INTO {MONITOR} AS t
            USING incoming_monitor AS s
            ON t.window_start = s.window_start AND t.device_id = s.device_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f"[monitor] batch={batch_id} windows updated:", flush=True)
        out.orderBy("window_start", "device_id").show(truncate=False)
    finally:
        out.unpersist()


events_query = (
    parsed.writeStream
    .foreachBatch(process_events)
    .outputMode("append")
    .option("checkpointLocation", "/opt/spark/checkpoint/events")
    .trigger(processingTime="5 seconds")
    .start()
)

# Мониторинг: очень позднее событие не меняет закрытое окно, но уже сохранено
# в Iceberg-таблице events и попадёт в пересчитанный batch-отчёт.
monitor = (
    parsed.filter(VALID)
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window(F.col("event_time"), "1 minute").alias("w"), F.col("device_id"))
    .agg(F.size(F.collect_set("event_id")).alias("event_count"))
)

monitor_query = (
    monitor.writeStream
    .foreachBatch(upsert_monitor)
    .outputMode("update")
    .option("checkpointLocation", "/opt/spark/checkpoint/monitor")
    .trigger(processingTime="5 seconds")
    .start()
)

print("[ready] both streaming queries started", flush=True)
spark.streams.awaitAnyTermination()