"""
Consumes the `shopdb.public.orders` CDC topic and maintains a mirrored,
up-to-date Iceberg table (`demo.shop.orders`) using MERGE semantics.

Run inside the spark-iceberg container:
    docker exec -it cdc_spark spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
        /home/iceberg/spark-jobs/stream_orders_to_iceberg.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, from_json, row_number
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, LongType
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("orders-cdc-to-iceberg").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# --- 1. Set up the target Iceberg table (idempotent) -----------------------
# format-version 2 is required for row-level DELETE/UPDATE (merge-on-read).
spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.shop")
spark.sql("""
    CREATE TABLE IF NOT EXISTS demo.shop.orders (
        id            INT,
        customer_id   INT,
        status        STRING,
        total_amount  DOUBLE,
        created_at    STRING,
        updated_at    STRING,
        cancelled_at  STRING
    )
    USING iceberg
    TBLPROPERTIES ('format-version' = '2')
""")

# --- 2. Debezium envelope schema for the orders table -----------------------
# before/after mirror the Postgres row shape. Debezium wraps changes in
# {"payload": {"before": {...}, "after": {...}, "op": "c|u|d|r", "source": {...}}}
row_schema = StructType([
    StructField("id", IntegerType()),
    StructField("customer_id", IntegerType()),
    StructField("status", StringType()),
    StructField("total_amount", DoubleType()),
    StructField("created_at", StringType()),
    StructField("updated_at", StringType()),
    StructField("cancelled_at", StringType()),
])

envelope_schema = StructType([
    StructField("payload", StructType([
        StructField("before", row_schema, True),
        StructField("after", row_schema, True),
        StructField("op", StringType()),
        StructField("source", StructType([
            StructField("ts_ms", LongType(), True),
        ]), True),
    ]), True)
])

# --- 3. Read the raw Kafka stream -------------------------------------------
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "shopdb.public.orders")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw.select(from_json(col("value").cast("string"), envelope_schema).alias("data"))
    .select("data.payload.*")
)

# `id` comes from `after` on inserts/updates, but `after` is null on deletes —
# so we fall back to `before.id` to know which row to remove.
changes = parsed.select(
    coalesce(col("after.id"), col("before.id")).alias("id"),
    col("after.customer_id").alias("customer_id"),
    col("after.status").alias("status"),
    col("after.total_amount").alias("total_amount"),
    col("after.created_at").alias("created_at"),
    col("after.updated_at").alias("updated_at"),
    col("after.cancelled_at").alias("cancelled_at"),
    col("op").alias("op"),
    col("source.ts_ms").alias("ts_ms"),
)


def upsert_batch(batch_df, batch_id):
    """
    Runs once per microbatch. Two things matter here that a naive
    implementation misses:

    1. A single microbatch can contain multiple events for the same order
       (e.g. placed, then advanced to 'processing' seconds later). MERGE INTO
       fails if its source has duplicate join keys, so we keep only the
       latest event per id within the batch first.
    2. Deletes ('op' = 'd') must remove the row, not upsert a row full of
       nulls — that's why the MERGE has a distinct branch for it.
    """
    if batch_df.rdd.isEmpty():
        return

    window = Window.partitionBy("id").orderBy(col("ts_ms").desc())
    deduped = (
        batch_df.withColumn("rn", row_number().over(window))
        .filter("rn = 1")
        .drop("rn")
    )

    deduped.createOrReplaceTempView("orders_changes")

    batch_df.sparkSession.sql("""
        MERGE INTO demo.shop.orders t
        USING orders_changes s
        ON t.id = s.id
        WHEN MATCHED AND s.op = 'd' THEN DELETE
        WHEN MATCHED THEN UPDATE SET
            t.customer_id = s.customer_id,
            t.status = s.status,
            t.total_amount = s.total_amount,
            t.created_at = s.created_at,
            t.updated_at = s.updated_at,
            t.cancelled_at = s.cancelled_at
        WHEN NOT MATCHED AND s.op != 'd' THEN INSERT (
            id, customer_id, status, total_amount, created_at, updated_at, cancelled_at
        ) VALUES (
            s.id, s.customer_id, s.status, s.total_amount, s.created_at, s.updated_at, s.cancelled_at
        )
    """)
    print(f"[batch {batch_id}] merged {deduped.count()} deduped change(s) into demo.shop.orders")


query = (
    changes.writeStream
    .foreachBatch(upsert_batch)
    .option("checkpointLocation", "/home/iceberg/warehouse/_checkpoints/orders")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()