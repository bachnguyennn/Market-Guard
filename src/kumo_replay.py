"""Publish a BTC recording to Kafka and materialize its minute features with Spark."""

import argparse
import csv
import gzip
import json
import time
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.utils import StreamingQueryException

from .spark.kafka_to_delta import create_spark_session, read_kafka_stream

START_US = 1561939200000000  # 2019-07-01 00:00 UTC
MINUTES = 141
PACKET_SIZE = 200
SCHEMA = """array<struct<kind:string,source_row:long,received_us:long,trade_id:long,
price:double,amount:double,bid:double,ask:double>>"""


def packets(path, kind):
    packet = []
    with gzip.open(path, "rt", newline="") as source:
        for number, record in enumerate(csv.DictReader(source), 1):
            received = int(record["local_timestamp"])
            if received >= START_US + MINUTES * 60_000_000:
                break
            if received < START_US or record["symbol"] != "BTC-USD":
                continue
            row = {"kind": kind, "source_row": number, "received_us": received}
            if kind == "trade":
                row.update(
                    trade_id=int(record["id"]),
                    price=float(record["price"]),
                    amount=float(record["amount"]),
                )
            else:
                row.update(
                    bid=float(record["bid_price"] or "nan"),
                    ask=float(record["ask_price"] or "nan"),
                )
                if not 0 < row["bid"] <= row["ask"]:
                    continue
            packet.append(row)
            if len(packet) == PACKET_SIZE:
                yield packet
                packet = []
    if packet:
        yield packet


def publish(servers, topic, trades, quotes):
    config = {"bootstrap.servers": servers, "broker.address.family": "v4"}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, 2, 1)])[topic].result(timeout=30)
    producer = Producer(
        {**config, "enable.idempotence": True, "compression.type": "gzip"}
    )
    errors = []
    counts = {}

    def delivered(error, message):
        if error:
            errors.append(str(error))

    for partition, (kind, path) in enumerate([("trade", trades), ("quote", quotes)]):
        count = 0
        for packet in packets(path, kind):
            producer.produce(
                topic,
                partition=partition,
                value=json.dumps(packet, allow_nan=False),
                on_delivery=delivered,
            )
            producer.poll(0)
            count += len(packet)
        counts[kind] = count
    if producer.flush(90) or errors or not all(counts.values()):
        raise RuntimeError(f"Incomplete recording delivery: {counts}, {errors[:1]}")
    return counts


def minute_features(events):
    trades = (
        events.where("kind = 'trade'")
        .withColumn(
            "occurrence",
            F.row_number().over(Window.partitionBy("trade_id").orderBy("source_row")),
        )
        .where("occurrence = 1")
    )
    trade_minutes = (
        trades.groupBy("minute_start")
        .agg(
            F.sum(F.col("price") * F.col("amount")).alias("notional_volume"),
            F.sum("amount").alias("amount"),
            F.count("*").alias("trade_count"),
            F.max("source_row").alias("last_trade_row"),
            F.min_by(
                F.struct("source_row", "trade_id", "partition", "offset"), "source_row"
            ).alias("trade_ref"),
        )
        .withColumn("vwap", F.col("notional_volume") / F.col("amount"))
    )
    quotes = events.where("kind = 'quote'").withColumn(
        "spread", 20000 * (F.col("ask") - F.col("bid")) / (F.col("ask") + F.col("bid"))
    )
    quote_minutes = quotes.groupBy("minute_start").agg(
        F.median("spread").alias("spread_bps"),
        F.count("*").alias("quote_count"),
        F.max("source_row").alias("last_quote_row"),
        F.min_by(F.struct("source_row", "partition", "offset"), "source_row").alias(
            "quote_ref"
        ),
    )
    calendar = events.sparkSession.range(MINUTES).selectExpr(
        f"timestamp_micros({START_US}L + id * 60000000L) AS minute_start"
    )
    frame = calendar.join(trade_minutes, "minute_start", "left").join(
        quote_minutes, "minute_start", "left"
    )
    previous = F.lag("vwap").over(Window.orderBy("minute_start"))
    return frame.withColumn("price_return", F.col("vwap") / previous - 1).selectExpr(
        "minute_start",
        "price_return",
        "notional_volume",
        "trade_count",
        "spread_bps",
        "coalesce(quote_count, 0) as quote_count",
        "trade_ref.source_row as trade_source_row",
        "last_trade_row",
        "last_quote_row",
        "trade_ref.trade_id as example_trade_id",
        "trade_ref.offset as trade_packet_offset",
        "quote_ref.source_row as quote_source_row",
        "quote_ref.offset as quote_packet_offset",
    )


def worker(directory, servers, topic, fail_after_write, reference):
    spark = create_spark_session("MarketGuard-Kumo-Replay", "local[2]")
    delta = str(directory / "events")
    fault = directory / "interrupted.json"
    try:
        stream = (
            read_kafka_stream(spark, servers, topic)
            .select(
                "partition",
                "offset",
                F.explode(F.from_json(F.col("value").cast("string"), SCHEMA)).alias(
                    "e"
                ),
            )
            .select("partition", "offset", "e.*")
            .withColumn(
                "minute_start",
                F.date_trunc("minute", F.timestamp_micros("received_us")),
            )
        )

        def write_batch(batch, batch_id):
            batch.write.format("delta").mode("append").option("txnAppId", topic).option(
                "txnVersion", batch_id
            ).save(delta)
            if fail_after_write:
                fault.write_text(
                    json.dumps({"batch_id": batch_id, "time": time.time()})
                )
                raise RuntimeError("Injected interruption after Delta commit")

        query = (
            stream.writeStream.foreachBatch(write_batch)
            .option("checkpointLocation", str(directory / "checkpoint"))
            .trigger(availableNow=True)
            .start()
        )
        try:
            query.awaitTermination()
        except StreamingQueryException as error:
            if (
                fail_after_write
                and fault.exists()
                and "Injected interruption" in str(error)
            ):
                return 86
            raise
        if fail_after_write:
            raise RuntimeError("The requested interruption did not occur")
        recovered_at = time.time()
        events = spark.read.format("delta").load(delta)
        counts = {r.kind: r["count"] for r in events.groupBy("kind").count().collect()}
        if reference:
            original = (
                spark.read.format("delta")
                .load(str(reference / "events"))
                .select(*events.columns)
            )
            if original.exceptAll(events).take(1) or events.exceptAll(original).take(1):
                raise ValueError("Recovered events differ from the uninterrupted run")
        minute_features(events).write.parquet(str(directory / "minutes"))
        (directory / "worker.json").write_text(
            json.dumps({"counts": counts, "drained_at": recovered_at})
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("servers")
    parser.add_argument("topic")
    parser.add_argument("--interrupt", action="store_true")
    parser.add_argument("--reference", type=Path)
    args = parser.parse_args()
    raise SystemExit(
        worker(args.directory, args.servers, args.topic, args.interrupt, args.reference)
    )
