"""Spark side: session, shared transformation, Kafka -> Delta query with T4 logging."""
from __future__ import annotations

import json
import threading
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from capstone.narrate import say

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

SCHEMA = T.StructType([
    T.StructField("event_id", T.LongType()),
    T.StructField("replay_ts_ms", T.LongType()),
    T.StructField("tpep_pickup_datetime", T.StringType()),
    T.StructField("PULocationID", T.LongType()),
    T.StructField("DOLocationID", T.LongType()),
    T.StructField("trip_distance", T.DoubleType()),
    T.StructField("fare_amount", T.DoubleType()),
    T.StructField("total_amount", T.DoubleType()),
])


def spark_session(cfg: dict) -> SparkSession:
    from delta import configure_spark_with_delta_pip

    s = cfg["spark"]
    b = (SparkSession.builder.appName("capstone").master(s["master"])
         .config("spark.driver.memory", s["driver_memory"])
         .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.ui.port", "4040")
         .config("spark.sql.streaming.ui.enabled", "true"))
    spark = configure_spark_with_delta_pip(b, extra_packages=[KAFKA_PKG]).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def transform(df: DataFrame) -> DataFrame:
    """The one transformation used by streaming and by the batch reference."""
    return (df.filter((F.col("trip_distance") > 0) & (F.col("total_amount") > 0))
              .withColumn("fare_per_mile", F.col("fare_amount") / F.col("trip_distance"))
              .withColumn("pickup_hour", F.hour(F.to_timestamp("tpep_pickup_datetime"))))


class BatchSink:
    """foreachBatch target (runs on the driver). Two Spark jobs per batch.

    1. One aggregation: rows, event_id range, and the 5th percentile of
       replay_ts_ms. Since latency = commit - replay_ts, the batch p95 latency
       is commit_ms - (5th percentile of replay_ts).
    2. One Delta append with txnAppId/txnVersion: a batch re-executed after a
       restart is skipped by Delta instead of duplicated.
    T4 = wall clock right after the commit returns, kept per batch_id (the
    FIRST successful commit wins); output rows carry batch_id so record-level
    latency is a join after the run.
    """

    def __init__(self, out_path: str, app_id: str):
        self.out, self.app = out_path, app_id
        self.events: list[dict] = []
        self.commit_ms: dict[int, int] = {}
        self._lock = threading.Lock()

    def __call__(self, df: DataFrame, batch_id: int) -> None:
        t_start = time.time()
        df = df.persist()
        s = df.agg(F.count("*").alias("n"), F.min("event_id").alias("lo"), F.max("event_id").alias("hi"),
                   F.percentile_approx("replay_ts_ms", 0.05).alias("q05")).first()
        n, commit_ms, p95 = s["n"], None, None
        t_agg = time.time()
        if n:
            (df.withColumn("batch_id", F.lit(batch_id)).write.format("delta").mode("append")
               .option("txnAppId", self.app).option("txnVersion", batch_id).save(self.out))
            commit_ms = int(time.time() * 1000)
            p95 = commit_ms - s["q05"]
            say("spark", f"batch {batch_id}: read {n:,} records (event_id {s['lo']}..{s['hi']}) -> committed to Delta "
                         f"in {commit_ms / 1000 - t_start:.2f}s (read+stats {t_agg - t_start:.2f}s, Delta write "
                         f"{commit_ms / 1000 - t_agg:.2f}s), batch p95 latency {p95:,}ms",
                event="batch", batch_id=batch_id, rows=n, commit_ms=commit_ms, p95_ms=p95, dur_s=time.time() - t_start,
                read_s=t_agg - t_start, write_s=commit_ms / 1000 - t_agg, first_id=s["lo"], last_id=s["hi"])
        else:
            say("spark", f"batch {batch_id}: no new records in Kafka", event="batch", batch_id=batch_id, rows=0)
        df.unpersist()
        with self._lock:
            self.events.append({"batch_id": batch_id, "rows": n, "commit_ms": commit_ms, "p95_ms": p95,
                                "start_s": t_start, "dur_s": time.time() - t_start})
            if commit_ms and batch_id not in self.commit_ms:
                self.commit_ms[batch_id] = commit_ms

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(self.events)

    def commit_times(self) -> dict[int, int]:
        with self._lock:
            return dict(self.commit_ms)


def start_query(spark: SparkSession, cfg: dict, trigger_s: float, checkpoint: str, sink: BatchSink):
    k = cfg["kafka"]
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", k["bootstrap"]).option("subscribe", k["topic"])
           .option("startingOffsets", "earliest").option("failOnDataLoss", "true").load())
    parsed = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r")).select("r.*")
    return (transform(parsed).writeStream.foreachBatch(sink)
            .option("checkpointLocation", checkpoint)
            .trigger(processingTime=f"{trigger_s:g} seconds").start())


def _offsets(v) -> dict:
    return json.loads(v) if isinstance(v, str) else (v or {})


class KafkaBacklog:
    """Real backlog: records in Kafka NOW minus where the last finished batch stopped.

    Spark's progress cannot give this. Its `latestOffset` is the log end at the moment the
    batch was PLANNED; with no `maxOffsetsPerTrigger` every batch takes everything that was
    there, so `latestOffset - endOffset` is always 0 (Lab 4, 2026-11-15). Records that arrive
    while a batch runs are invisible to it. So we ask Kafka for the current high watermark.
    """

    def __init__(self, bootstrap: str, topic: str):
        from confluent_kafka import Consumer

        self.topic = topic
        self.c = Consumer({"bootstrap.servers": bootstrap, "group.id": "capstone-backlog-probe",
                           "enable.auto.commit": False})
        self.last_done: dict = {}
        self.last_high: tuple[float, int] | None = None   # (time, total high watermark) for the arrival rate
        self.rate = 0.0                                   # records/s written to Kafka since the previous call

    def __call__(self, progress: dict | None) -> int:
        from confluent_kafka import TopicPartition

        done = {}
        for src in (progress or {}).get("sources", []):
            done.update(_offsets(src.get("endOffset")).get(self.topic, {}))
        # A freshly restarted query has no progress until its first batch finishes. Its position did not
        # change (it resumes from the checkpoint), so keep the last known offsets; otherwise every record
        # ever written would look "waiting" and fake a backlog spike right after each restart.
        if done:
            self.last_done = done
        else:
            done = self.last_done
        parts = self.c.list_topics(self.topic, timeout=5).topics[self.topic].partitions
        total, high_sum = 0, 0
        for p in parts:
            _, high = self.c.get_watermark_offsets(TopicPartition(self.topic, p), timeout=5, cached=False)
            total += max(0, high - int(done.get(str(p), 0)))
            high_sum += high
        # Arrival rate from the producer side: unlike Spark's inputRowsPerSecond it does not drop to 0 while a
        # query restarts or depend on the trigger.
        now = time.time()
        if self.last_high is not None and now > self.last_high[0]:
            self.rate = (high_sum - self.last_high[1]) / (now - self.last_high[0])
        self.last_high = (now, high_sum)
        return total

    def close(self) -> None:
        self.c.close()


def backlog_from_progress(progress: dict | None) -> int:
    """Backlog AS SEEN WHEN THE LAST BATCH WAS PLANNED (latestOffset - endOffset). Usually 0 without
    maxOffsetsPerTrigger; kept only to show the difference. Use KafkaBacklog for the real value."""
    if not progress:
        return 0
    total = 0
    for src in progress.get("sources", []):
        latest, end = src.get("latestOffset"), src.get("endOffset")
        latest = json.loads(latest) if isinstance(latest, str) else latest
        end = json.loads(end) if isinstance(end, str) else end
        if not latest or not end:
            continue
        for topic, parts in latest.items():
            for p, off in parts.items():
                total += max(0, int(off) - int(end.get(topic, {}).get(p, 0)))
    return total
