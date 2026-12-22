#!/usr/bin/env python3
"""Project 18, Flights over the Nile Delta: Spark Structured Streaming job.

Reads the Kafka topic flights-egypt, parses each message with an explicit schema, applies the ground filter
as a second guard behind NiFi, and prints, per five minute event time window and per origin country, the
number of aircraft with the average altitude and the average velocity.

Data: The OpenSky Network, https://opensky-network.org . Research and non commercial use.
"""

import argparse
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

# The message NiFi publishes: AttributesToJSON writes every attribute value as a JSON string, so the schema
# describes strings and the job casts them explicitly. Anything else would silently produce nulls.
MESSAGE_SCHEMA = StructType([
    StructField("origin_country", StringType(), True),
    StructField("altitude_m", StringType(), True),
    StructField("velocity_ms", StringType(), True),
    StructField("on_ground", StringType(), True),
    StructField("snapshot_time", StringType(), True),
    StructField("source", StringType(), True),
])


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Flights over the Nile Delta, Spark Structured Streaming job")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="flights-egypt")
    parser.add_argument("--checkpoint", default="./checkpoint/flights-egypt")
    parser.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"],
                        help="earliest replays the topic so a test is repeatable, latest reads only new data")
    parser.add_argument("--window", default="5 minutes")
    parser.add_argument("--watermark", default="10 minutes")
    parser.add_argument("--output-mode", default="append", choices=["append", "update"],
                        help="append prints a window once the watermark closes it, update prints changes")
    parser.add_argument("--trigger", default="10 seconds", help="processing time trigger, empty for continuous")
    parser.add_argument("--run-seconds", type=int, default=0,
                        help="stop the query after this many seconds, 0 to run until interrupted")
    parser.add_argument("--pretty", action="store_true",
                        help="print a sorted table per micro batch instead of the raw console sink")
    return parser.parse_args(argv)


def read_stream(spark, args):
    return (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .load())


def prepare(raw):
    parsed = (raw.selectExpr("CAST(value AS STRING) AS json")
                 .select(F.from_json(F.col("json"), MESSAGE_SCHEMA).alias("m"))
                 .select("m.*"))
    typed = (parsed
             .withColumn("altitude_m", F.col("altitude_m").cast("double"))
             .withColumn("velocity_ms", F.col("velocity_ms").cast("double"))
             .withColumn("snapshot_time", F.col("snapshot_time").cast("long"))
             .withColumn("event_time", F.to_timestamp(F.from_unixtime(F.col("snapshot_time")))))
    return (typed
            .filter(F.lower(F.trim(F.col("on_ground"))) == F.lit("false"))
            .filter(F.col("altitude_m").isNotNull())
            .filter(F.col("velocity_ms").isNotNull())
            .filter(F.col("origin_country").isNotNull() & (F.trim(F.col("origin_country")) != F.lit(""))))


def aggregate(airborne, args):
    return (airborne
            .withWatermark("event_time", args.watermark)
            .groupBy(F.window(F.col("event_time"), args.window), F.col("origin_country"))
            .agg(F.count(F.lit(1)).alias("aircraft"),
                 F.round(F.avg("altitude_m"), 1).alias("avg_altitude_m"),
                 F.round(F.avg("velocity_ms"), 1).alias("avg_velocity_ms"))
            .select(F.date_format(F.col("window.start"), "yyyy-MM-dd HH:mm:ss").alias("window_start"),
                    F.date_format(F.col("window.end"), "yyyy-MM-dd HH:mm:ss").alias("window_end"),
                    F.col("origin_country"),
                    F.col("aircraft"),
                    F.col("avg_altitude_m"),
                    F.col("avg_velocity_ms")))


def print_batch(batch_df, batch_id):
    rows = batch_df.orderBy(F.col("window_start").asc(), F.col("aircraft").desc(),
                            F.col("origin_country").asc()).collect()
    if not rows:
        return
    print("")
    print("batch %d, %d row(s)" % (batch_id, len(rows)))
    print("%-21s %-23s %8s %15s %16s" % ("window_start_utc", "origin_country", "aircraft",
                                         "avg_altitude_m", "avg_velocity_ms"))
    print("-" * 88)
    for row in rows:
        print("%-21s %-23s %8d %15.1f %16.1f" % (
            row["window_start"], row["origin_country"], row["aircraft"],
            row["avg_altitude_m"], row["avg_velocity_ms"]))
    print("-" * 88)
    print("Data: The OpenSky Network, https://opensky-network.org")
    sys.stdout.flush()


def main(argv=None):
    args = parse_args(argv)
    spark = (SparkSession.builder
             .appName("Flights over the Nile Delta")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    query_df = aggregate(prepare(read_stream(spark, args)), args)
    writer = query_df.writeStream.outputMode(args.output_mode).option("checkpointLocation", args.checkpoint)
    if args.trigger:
        writer = writer.trigger(processingTime=args.trigger)
    if args.pretty:
        query = writer.foreachBatch(print_batch).start()
    else:
        query = writer.format("console").option("truncate", "false").start()

    try:
        if args.run_seconds > 0:
            query.awaitTermination(args.run_seconds)
            query.stop()
            spark.stop()
        else:
            query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
