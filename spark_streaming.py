#!/usr/bin/env python3
"""
Spark Streaming Script - UPDATED (no packages config)
"""
import os
import sys

os.environ['PYSPARK_PYTHON'] = 'python'
os.environ['PYSPARK_DRIVER_PYTHON'] = 'python'

import socketserver
if not hasattr(socketserver, 'UnixStreamServer'):
    class UnixStreamServer:
        pass
    socketserver.UnixStreamServer = UnixStreamServer

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_date, current_timestamp
from pyspark.sql.types import *

print("=" * 60)
print("STARTING SPARK STREAMING")
print("=" * 60)

# Directories
CHECKPOINT_DIR = "/tmp/checkpoints"
KPI_OUTPUT_DIR = "/tmp/data/stocks_kpi"
OHLC_OUTPUT_DIR = "/tmp/data/stocks_ohlc"

# Create directories
import subprocess
subprocess.run(["mkdir", "-p", CHECKPOINT_DIR], check=False)
subprocess.run(["mkdir", "-p", KPI_OUTPUT_DIR], check=False)
subprocess.run(["mkdir", "-p", OHLC_OUTPUT_DIR], check=False)

# Create Spark Session WITHOUT packages config (using local JARs)
spark = SparkSession.builder \
    .appName("StockMarketStreaming") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.kafka:kafka-clients:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Schemas
kpi_schema = StructType([
    StructField("ticker", StringType()),
    StructField("date", StringType()),
    StructField("close", DoubleType()),
    StructField("daily_return", DoubleType()),
    StructField("cumulative_return", DoubleType()),
    StructField("volume", LongType()),
    StructField("timestamp", StringType())
])

ohlc_schema = StructType([
    StructField("ticker", StringType()),
    StructField("date", StringType()),
    StructField("open", DoubleType()),
    StructField("high", DoubleType()),
    StructField("low", DoubleType()),
    StructField("close", DoubleType()),
    StructField("volume", LongType()),
    StructField("timestamp", StringType())
])

def start_kpi_stream():
    print("Starting KPI stream...")
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "stocks_kpi") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    parsed = df.select(
        from_json(col("value").cast("string"), kpi_schema).alias("data"),
        current_timestamp().alias("processing_time")
    ).select("data.*", "processing_time")
    
    parsed = parsed.withColumn("date", to_date(col("date")))
    
    query = parsed.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", KPI_OUTPUT_DIR) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/kpi") \
        .trigger(processingTime="30 seconds") \
        .start()
    
    return query

def start_ohlc_stream():
    print("Starting OHLC stream...")
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "stocks_ohlc") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    parsed = df.select(
        from_json(col("value").cast("string"), ohlc_schema).alias("data"),
        current_timestamp().alias("processing_time")
    ).select("data.*", "processing_time")
    
    parsed = parsed.withColumn("date", to_date(col("date")))
    
    query = parsed.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", OHLC_OUTPUT_DIR) \
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/ohlc") \
        .trigger(processingTime="30 seconds") \
        .start()
    
    return query

def main():
    try:
        kpi_query = start_kpi_stream()
        ohlc_query = start_ohlc_stream()
        
        print("\n" + "=" * 60)
        print("STREAMS STARTED SUCCESSFULLY!")
        print("=" * 60)
        print(f"KPI Data: {KPI_OUTPUT_DIR}")
        print(f"OHLC Data: {OHLC_OUTPUT_DIR}")
        print(f"Checkpoints: {CHECKPOINT_DIR}")
        print("\nWaiting for data...\n")
        print("=" * 60)
        
        # Console monitoring
        console_query = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "stocks_kpi") \
            .option("startingOffsets", "latest") \
            .load() \
            .selectExpr("CAST(value AS STRING) as message") \
            .writeStream \
            .outputMode("append") \
            .format("console") \
            .trigger(processingTime="10 seconds") \
            .start()
        
        spark.streams.awaitAnyTermination()
        
    except Exception as e:
        print(f"\nERROR: {e}")
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()
        print("\nSpark session stopped.")

if __name__ == "__main__":
    main()