# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze ingestion with Auto Loader
# MAGIC
# MAGIC Reads newline-delimited JSON dropped by `bridge_consumer.py` into
# MAGIC `landing/orders/` and `landing/payments/`, with an **explicit schema**
# MAGIC (never inference — see Report Q3), and builds `silver_order_lines`.
# MAGIC
# MAGIC Serverless only supports `Trigger.AvailableNow()` (Section 7.3), so every
# MAGIC write here goes through the shared `run_pass()` / `demo_loop()` helpers
# MAGIC defined below — never an always-on stream.
from databricks.sdk.runtime import spark, display

# COMMAND ----------

CATALOG = "qsr_stream_cat"
SCHEMA = "qsr_stream"
VOL = f"/Volumes/{CATALOG}/{SCHEMA}/landing"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, ArrayType
)

orders_schema = StructType([
    StructField("order_id", StringType()),
    StructField("store_id", StringType()),
    StructField("channel", StringType()),
    StructField("payment_method", StringType()),
    StructField("order_ts", StringType()),   # parsed to event_time below; keep raw string in bronze
    StructField("currency", StringType()),
    StructField("order_total", DoubleType()),
    StructField("items", ArrayType(StructType([
        StructField("item_id", StringType()),
        StructField("qty", IntegerType()),
        StructField("unit_price", DoubleType()),
    ]))),
])

payments_schema = StructType([
    StructField("payment_id", StringType()),
    StructField("order_id", StringType()),
    StructField("payment_ts", StringType()),
    StructField("status", StringType()),
    StructField("amount", DoubleType()),
    StructField("method", StringType()),
])

# COMMAND ----------

# MAGIC %md ## Bronze: orders

# COMMAND ----------

bronze_orders_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(orders_schema)
    .option("cloudFiles.schemaLocation", f"{VOL}/_schemas/orders")
    .load(f"{VOL}/orders")
    .withColumn("_file_name", F.col("_metadata.file_name"))
    .withColumn("ingest_ts", F.current_timestamp())          # processing time
    .withColumn("event_time", F.to_timestamp("order_ts"))    # event time, named distinctly
)

# COMMAND ----------

# MAGIC %md ## Bronze: payments

# COMMAND ----------

bronze_payments_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(payments_schema)
    .option("cloudFiles.schemaLocation", f"{VOL}/_schemas/payments")
    .load(f"{VOL}/payments")
    .withColumn("_file_name", F.col("_metadata.file_name"))
    .withColumn("ingest_ts", F.current_timestamp())
    .withColumn("event_time", F.to_timestamp("payment_ts"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared `AvailableNow` helper (Section 7.3)
# MAGIC
# MAGIC Every remaining notebook reuses these two functions. Keep `passes` bounded
# MAGIC — never `while True` (quota warning, Section 3).

# COMMAND ----------

import time

def run_pass(streaming_df, checkpoint, table, label, output_mode="append"):
    q = (streaming_df.writeStream
         .outputMode(output_mode)
         .option("checkpointLocation", checkpoint)
         .trigger(availableNow=True)
         .toTable(table))
    q.awaitTermination()

    p = q.lastProgress or {}
    wm = (p.get("eventTime") or {}).get("watermark", "-")
    dropped = sum(op.get("numRowsDroppedByWatermark", 0) or 0
                  for op in (p.get("stateOperators") or []))
    print(f"[{label}] batch={p.get('batchId')} rows={p.get('numInputRows')} "
          f"watermark={wm} droppedByWatermark={dropped}")
    return p


def demo_loop(streaming_df, checkpoint, table, label, passes=10, sleep_s=15):
    for i in range(1, passes + 1):
        print(f"--- {label} pass {i}/{passes} ---")
        run_pass(streaming_df, checkpoint, table, label)
        time.sleep(sleep_s)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run a few passes to land `bronze_orders` / `bronze_payments`
# MAGIC
# MAGIC Make sure `producer.py` and `bridge_consumer.py` are both running on your
# MAGIC laptop before you run these cells, or the first pass will process 0 rows
# MAGIC (correct behaviour — nothing has arrived yet).

# COMMAND ----------

demo_loop(bronze_orders_stream, f"{VOL}/_checkpoints/bronze_orders",
          f"{CATALOG}.{SCHEMA}.bronze_orders", "bronze_orders", passes=5, sleep_s=15)

# COMMAND ----------

demo_loop(bronze_payments_stream, f"{VOL}/_checkpoints/bronze_payments",
          f"{CATALOG}.{SCHEMA}.bronze_payments", "bronze_payments", passes=5, sleep_s=15)

# COMMAND ----------

# MAGIC %md ## Silver: one row per order line

# COMMAND ----------

silver_order_lines_stream = (
    spark.readStream.table(f"{CATALOG}.{SCHEMA}.bronze_orders")
    .withColumn("item", F.explode("items"))
    .select(
        "order_id", "store_id", "channel", "payment_method",
        "event_time", "currency",
        F.col("item.item_id").alias("item_id"),
        F.col("item.qty").alias("qty"),
        F.col("item.unit_price").alias("unit_price"),
        (F.col("item.qty") * F.col("item.unit_price")).alias("line_amount"),
        F.to_date("event_time").alias("order_date"),
        "_file_name", "ingest_ts",
    )
)

demo_loop(silver_order_lines_stream, f"{VOL}/_checkpoints/silver_order_lines",
          f"{CATALOG}.{SCHEMA}.silver_order_lines", "silver_order_lines",
          passes=5, sleep_s=15)

# COMMAND ----------

# MAGIC %md ## Sanity checks

# COMMAND ----------

display(spark.sql(f"SELECT count(*) AS n FROM {CATALOG}.{SCHEMA}.bronze_orders"))
display(spark.sql(f"SELECT count(*) AS n FROM {CATALOG}.{SCHEMA}.bronze_payments"))
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.silver_order_lines ORDER BY event_time DESC LIMIT 20"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Report Q1 — compare event time vs processing time
# MAGIC
# MAGIC Use this to find a concrete row where `order_ts` and `ingest_ts` differ by
# MAGIC more than a minute (easiest right after running `producer.py` with
# MAGIC `--very-late-pct` > 0).

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT order_id, order_ts, ingest_ts,
               (unix_timestamp(ingest_ts) - unix_timestamp(to_timestamp(order_ts))) AS lag_seconds
        FROM {CATALOG}.{SCHEMA}.bronze_orders
        ORDER BY lag_seconds DESC
        LIMIT 10
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stop all streams before ending the session (quota warning, Section 3)

# COMMAND ----------

for s in spark.streams.active:
    print("stopping:", s.name or s.id)
    s.stop()