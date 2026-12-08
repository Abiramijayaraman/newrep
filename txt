
============================================================
common/producer_databricks.py
============================================================

"""Azure Databricks automatic news and stock producer."""

import os
import time
import uuid
import logging
import threading
import concurrent.futures

from collections import deque
from kafka import KafkaProducer

from . import nse_delta
from . import providers_delta

from .providers import Simulator, live_quote, stable
from .news import fetch
from .settings import now, kafka_options
from .outbox_delta import Outbox
from .preview_delta import Preview
from .producer_state import write_status, write_audit

LOG = logging.getLogger(__name__)

NEWS_INTERVAL = 600
LIVE_POLL_SECONDS = 10
TICK_INTERVAL = 0.1
CLOCK_INTERVAL = 10
SUBSCRIPTION_INTERVAL = 1
REGISTRY_INTERVAL = 3600

BATCH_SIZE = 500
MAX_BUFFER = 30000


class AutomaticProducer:

    def __init__(
        self,
        spark,
        kind,
        mode="live",
        company_limit=None
    ):

        if kind not in ("stock", "news"):
            raise ValueError("Invalid producer kind")

        if mode not in ("live", "sim"):
            raise ValueError("Invalid producer mode")

        self.spark = spark
        self.kind = kind
        self.mode = mode
        self.company_limit = company_limit

        self.run_id = uuid.uuid4().hex

        self.topic = (
            "market-ticks"
            if kind == "stock"
            else "raw-news-events"
        )

        if mode == "sim":
            self.topic += "-sim"

        self.outbox = Outbox(
            spark,
            kind=kind,
            mode=mode
        )

        self.preview = Preview(
            spark,
            kind=kind,
            mode=mode
        )

        self.stop = threading.Event()
        self.lock = threading.RLock()

        self.buffer = deque()
        self.status_buffer = {}

        self.cache = {}
        self.seq = {}

        self.last_fetch = {}
        self.seen_request = {}
        self.jobs = {}

        self.rows = []

        self.normal = (
            concurrent.futures.ThreadPoolExecutor(
                max_workers=4
            )
        )

        self.priority = (
            concurrent.futures.ThreadPoolExecutor(
                max_workers=2
            )
        )

        self.generated = 0
        self.persisted = 0
        self.acknowledged = 0
        self.failed = 0
        self.fetched_companies = set()

        self.broker = None
        self.ticker_error = None

    # --------------------------------------------------------
    # 1. BROKER CONNECTION
    # --------------------------------------------------------

    def connect_broker(self):

        if self.broker is None:

            self.broker = KafkaProducer(
                bootstrap_servers=os.environ["KAFKA_BROKER"],
                **kafka_options(),
                acks="all",
                retries=5,
                linger_ms=10,
                max_block_ms=5000,
                request_timeout_ms=10000
            )

        return self.broker

    # --------------------------------------------------------
    # 2. ACTIVE COMPANY REGISTRY
    # --------------------------------------------------------

    def refresh_subscriptions(self):

        rows = nse_delta.active(self.spark)

        if self.company_limit is not None:

            rows = rows[:self.company_limit]

        active_symbols = {
            row["symbol"]
            for row in rows
        }

        with self.lock:

            self.rows = rows

            for symbol in list(self.cache):

                if symbol not in active_symbols:

                    self.cache.pop(symbol, None)

                    self.last_fetch.pop(symbol, None)

            for symbol in list(self.last_fetch):

                if symbol not in active_symbols:

                    self.last_fetch.pop(symbol, None)

                    self.seen_request.pop(symbol, None)

    # --------------------------------------------------------
    # 3. BUFFERED EVENT GENERATION
    # --------------------------------------------------------

    def enqueue(self, events):

        if not events:
            return

        with self.lock:

            if len(self.buffer) + len(events) > MAX_BUFFER:

                raise RuntimeError(
                    "Producer buffer capacity exceeded"
                )

            for event in events:

                payload = dict(event)
                payload["mode"] = self.mode

                self.buffer.append(payload)

            self.generated += len(events)

    # --------------------------------------------------------
    # 4. INDEPENDENT 100MS STOCK TICKER
    # --------------------------------------------------------

    def ticker(self):

        deadline = time.monotonic()

        try:

            while not self.stop.is_set():

                timestamp = now()
                events = []

                with self.lock:

                    for symbol, state in self.cache.items():

                        self.seq[symbol] = (
                            self.seq.get(symbol, 0) + 1
                        )

                        sequence = self.seq[symbol]

                        if self.mode == "live":

                            event = dict(state)
                            event["snapshot"] = True

                        else:

                            event = state.next(
                                symbol,
                                self.run_id,
                                sequence,
                                timestamp
                            )

                        event["publication_id"] = stable(
                            self.run_id,
                            symbol,
                            sequence
                        )

                        event["published_at"] = (
                            timestamp.isoformat()
                        )

                        events.append(event)

                self.enqueue(events)

                deadline += TICK_INTERVAL

                current = time.monotonic()

                if deadline < current:
                    deadline = current

                self.stop.wait(
                    max(0, deadline - current)
                )

        except Exception as error:

            self.ticker_error = error
            self.stop.set()

    # --------------------------------------------------------
    # 5. FETCH ACTUAL NEWS / STOCK / REFERENCE DATA
    # --------------------------------------------------------

    def fetch_company(self, row):

        if self.kind == "news":

            return fetch(row)

        if self.mode == "live":

            return live_quote(row)

        return providers_delta.reference(
            self.spark,
            row["symbol"]
        )

    # --------------------------------------------------------
    # 6. PRIORITY FETCH SCHEDULING
    # --------------------------------------------------------

    def schedule_fetches(self):

        current = time.monotonic()

        interval = (
            NEWS_INTERVAL
            if self.kind == "news"
            else LIVE_POLL_SECONDS
            if self.mode == "live"
            else 86400
        )

        rows = sorted(
            self.rows,
            key=lambda row: (
                bool(row["leased"]),
                row["requested_at"]
            ),
            reverse=True
        )

        for row in rows:

            symbol = row["symbol"]
            request = row["requested_at"]

            if symbol in self.jobs:
                continue

            urgent = (
                (
                    symbol in self.seen_request
                    and request > self.seen_request[symbol]
                )
                or (
                    symbol not in self.seen_request
                    and (
                        not row["nifty50"]
                        or row["leased"]
                    )
                )
            )

            if (
                not urgent
                and current - self.last_fetch.get(
                    symbol, -1e9
                ) < interval
            ):
                continue

            if (
                self.kind == "stock"
                and self.mode == "sim"
                and symbol in self.cache
            ):
                continue

            normal_count = sum(
                not job[2]
                for job in self.jobs.values()
            )

            urgent_count = sum(
                job[2]
                for job in self.jobs.values()
            )

            if urgent and urgent_count >= 2:
                continue

            if not urgent and normal_count >= 4:
                continue

            executor = (
                self.priority
                if urgent
                else self.normal
            )

            future = executor.submit(
                self.fetch_company,
                row
            )

            self.jobs[symbol] = (
                future,
                request,
                urgent
            )

    # --------------------------------------------------------
    # 7. PROCESS COMPLETED FETCHES
    # --------------------------------------------------------

    def collect_fetches(self):

        active_symbols = {
            row["symbol"]
            for row in self.rows
        }

        for symbol, job in list(self.jobs.items()):

            future, request, urgent = job

            if not future.done():
                continue

            del self.jobs[symbol]

            self.last_fetch[symbol] = (
                time.monotonic()
            )

            self.seen_request[symbol] = request

            if symbol not in active_symbols:
                continue

            try:

                result = future.result()

                if self.kind == "news":

                    self.enqueue(result)

                    status = "FETCHED"

                    detail = (
                        str(len(result))
                        + " RSS entries"
                    )

                elif self.mode == "live":

                    with self.lock:

                        old = self.cache.get(symbol)

                        if (
                            old
                            and result["timestamp_quality"]
                            == "fetch"
                            and old["source"]
                            == result["source"]
                            and old["price"]
                            == result["price"]
                        ):

                            result["event_id"] = (
                                old["event_id"]
                            )

                            result["event_time"] = (
                                old["event_time"]
                            )

                        elif (
                            result["timestamp_quality"]
                            == "fetch"
                        ):

                            result["event_id"] = stable(
                                result["event_id"],
                                result["fetched_at"]
                            )

                        self.cache[symbol] = result

                    status = "LIVE_QUOTE"

                    detail = (
                        result["source"]
                        + " | Observation: "
                        + result["event_time"]
                    )

                else:

                    with self.lock:

                        if symbol not in self.cache:

                            self.cache[symbol] = Simulator(
                                result,
                                int(
                                    stable(
                                        self.run_id,
                                        symbol
                                    )[:12],
                                    16
                                )
                            )

                    status = "SIMULATING"

                    detail = (
                        "Previous close: "
                        + str(result["close"])
                    )

                self.fetched_companies.add(symbol)

                self.status_buffer[symbol] = {
                    "symbol": symbol,
                    "status": status,
                    "detail": detail
                }

            except Exception as error:

                self.status_buffer[symbol] = {
                    "symbol": symbol,
                    "status": "UNAVAILABLE",
                    "detail": type(error).__name__
                }

                LOG.warning(
                    "%s fetch failed: %s",
                    symbol,
                    type(error).__name__
                )

    # --------------------------------------------------------
    # 8. CONTROL / CLOCK EVENTS
    # --------------------------------------------------------

    def emit_clock(self):

        timestamp = now().isoformat()

        identity = stable(
            self.run_id,
            self.kind,
            timestamp
        )

        self.enqueue([{
            "kind": self.kind,
            "symbol": "__CLOCK__",
            "event_id": identity,
            "article_id": identity,
            "delivery_id": identity,
            "event_time": timestamp,
            "published_at": timestamp,
            "fetched_at": timestamp,
            "control": True,
            "mode": self.mode
        }])

    # --------------------------------------------------------
    # 9. PERSIST BUFFERED EVENTS IN AZURE
    # --------------------------------------------------------

    def persist_batch(self):

        with self.lock:

            batch = list(self.buffer)[:BATCH_SIZE]

        if not batch:
            return 0

        # Do not remove buffered events until Delta commits.

        self.outbox.put(
            self.topic,
            batch
        )

        with self.lock:

            for _ in batch:

                self.buffer.popleft()

        self.persisted += len(batch)

        # Preview only after successful persistence.

        self.preview.offer(batch)

        return len(batch)

    # --------------------------------------------------------
    # 10. PUBLISH DURABLE EVENTS
    # --------------------------------------------------------

    def publish_batch(self):

        broker = self.connect_broker()

        result = self.outbox.publish_once(
            broker,
            limit=BATCH_SIZE
        )

        self.acknowledged += result["acknowledged"]

        self.failed += result["failed"]

        return result

    # --------------------------------------------------------
    # 11. PERSIST PREVIEW AND PROVIDER STATUS
    # --------------------------------------------------------

    def flush_metadata(self):

        try:

            self.preview.flush()

        except Exception as error:

            LOG.warning(
                "Preview flush failed: %s",
                type(error).__name__
            )

        if self.status_buffer:

            records = list(
                self.status_buffer.values()
            )

            write_status(
                self.spark,
                self.mode,
                self.kind,
                records
            )

            self.status_buffer.clear()

    # --------------------------------------------------------
    # 12. AUTOMATIC PRODUCER EXECUTION
    # --------------------------------------------------------

    def run(self, duration_seconds=None):

        started = time.perf_counter()

        ticker_thread = None

        last_sub = -1e9
        last_clock = -1e9
        last_flush = -1e9
        last_metadata = -1e9

        next_registry = 0

        run_status = "SUCCESS"

        try:

            if self.kind == "stock":

                ticker_thread = threading.Thread(
                    target=self.ticker,
                    daemon=True
                )

                ticker_thread.start()

            while not self.stop.is_set():

                current = time.monotonic()

                if (
                    duration_seconds is not None
                    and time.perf_counter() - started
                    >= duration_seconds
                ):
                    break

                if (
                    self.kind == "news"
                    and current >= next_registry
                ):

                    try:

                        nse_delta.refresh(self.spark)

                    except Exception:

                        LOG.exception(
                            "Registry refresh failed"
                        )

                    next_registry = (
                        current + REGISTRY_INTERVAL
                    )

                if (
                    current - last_sub
                    >= SUBSCRIPTION_INTERVAL
                ):

                    try:

                        self.refresh_subscriptions()

                    except Exception:

                        LOG.exception(
                            "Subscription refresh failed"
                        )

                    last_sub = time.monotonic()

                self.collect_fetches()

                self.schedule_fetches()

                if (
                    current - last_clock
                    >= CLOCK_INTERVAL
                ):

                    self.emit_clock()

                    last_clock = time.monotonic()

                if (
                    current - last_flush >= 2
                    or len(self.buffer) >= BATCH_SIZE
                ):

                    self.persist_batch()

                    try:

                        self.publish_batch()

                    except Exception:

                        LOG.exception(
                            "Broker unavailable; "
                            "durable outbox retained"
                        )

                    last_flush = time.monotonic()

                if current - last_metadata >= 5:

                    self.flush_metadata()

                    last_metadata = time.monotonic()

                self.stop.wait(0.05)

            if self.ticker_error is not None:

                raise self.ticker_error

        except Exception:

            run_status = "FAILED"
            raise

        finally:

            self.stop.set()

            if ticker_thread is not None:

                ticker_thread.join(timeout=5)

            self.normal.shutdown(
                wait=True,
                cancel_futures=True
            )

            self.priority.shutdown(
                wait=True,
                cancel_futures=True
            )

            try:

                self.collect_fetches()

                # Persist all remaining buffered events.

                while self.buffer:

                    self.persist_batch()

                # Bounded final delivery attempts.

                for _ in range(10):

                    result = self.publish_batch()

                    if result["requested"] == 0:
                        break

                    if result["failed"] > 0:
                        break

                self.flush_metadata()

            except Exception:

                run_status = "FAILED"
                LOG.exception("Final producer flush failed")
                raise

            finally:

                if self.broker is not None:

                    self.broker.close(timeout=5)

                write_audit(
                    self.spark,
                    run_id=self.run_id,
                    mode=self.mode,
                    kind=self.kind,
                    stage="automatic_producer",
                    status=run_status,
                    input_count=self.generated,
                    output_count=self.acknowledged,
                    pending_count=self.outbox.pending_count(),
                    duration_ms=(
                        time.perf_counter() - started
                    ) * 1000,
                    details={
                        "persisted_attempts": self.persisted,
                        "failed_deliveries": self.failed,
                        "companies_fetched": len(
                            self.fetched_companies
                        ),
                        "remaining_buffer": len(
                            self.buffer
                        )
                    }
                )

        return {
            "run_id": self.run_id,
            "kind": self.kind,
            "mode": self.mode,
            "companies_fetched": len(
                self.fetched_companies
            ),
            "generated": self.generated,
            "persisted_attempts": self.persisted,
            "acknowledged": self.acknowledged,
            "failed_deliveries": self.failed,
            "pending": self.outbox.pending_count(),
            "remaining_buffer": len(self.buffer)
        }


============================================================
common/outbox_delta.py
============================================================

"""Persistent Azure Delta-backed producer outbox."""

import json
import uuid
import threading

from pyspark.sql import functions as F
from delta.tables import DeltaTable

OUTBOX_TABLE = "fintel.metadata.producer_outbox"

# Serialize operations within the same Python process.
LOCK = threading.RLock()


class Outbox:

    def __init__(self, spark, kind, mode="live",
                 table=OUTBOX_TABLE):

        if kind not in ("news", "stock"):
            raise ValueError("Invalid producer kind")

        if mode not in ("live", "sim"):
            raise ValueError("Invalid producer mode")

        self.spark = spark
        self.kind = kind
        self.mode = mode
        self.table = table

    def delivery_identity(self, event):
        """Preserve original delivery identity rules."""

        if event["kind"] == "news" and not event.get("control"):

            return (
                str(event["article_id"])
                + ":"
                + str(event["symbol"])
            )

        return str(
            event.get("publication_id")
            or event.get("delivery_id")
            or uuid.uuid4().hex
        )

    def scope(self):
        """Restrict operations to this producer and mode."""

        return (
            (F.col("mode") == self.mode)
            & (F.col("kind") == self.kind)
        )

    def put(self, topic, events):
        """Persist an entire event batch before publishing."""

        expected_topic = (
            "raw-news-events"
            if self.kind == "news"
            else "market-ticks"
        )

        if self.mode == "sim":
            expected_topic += "-sim"

        if topic != expected_topic:
            raise ValueError("Incorrect topic for producer mode")

        if not events:
            return []

        records = {}

        for event in events:

            if event["kind"] != self.kind:
                raise ValueError("Event kind mismatch")

            if event.get("mode", self.mode) != self.mode:
                raise ValueError("Event mode mismatch")

            identity = self.delivery_identity(event)

            payload = dict(event)
            payload["delivery_id"] = identity

            records[identity] = (
                identity,
                self.mode,
                self.kind,
                topic,
                str(event["symbol"]),
                json.dumps(payload, default=str)
            )

        source = self.spark.createDataFrame(
            list(records.values()),
            """
            delivery_id STRING,
            mode STRING,
            kind STRING,
            topic STRING,
            message_key STRING,
            payload STRING
            """
        )

        source = (
            source
            .withColumn("status", F.lit("PENDING"))
            .withColumn(
                "created_at",
                F.current_timestamp()
            )
            .withColumn(
                "sent_at",
                F.lit(None).cast("timestamp")
            )
            .withColumn(
                "attempts",
                F.lit(0).cast("int")
            )
            .withColumn(
                "last_error",
                F.lit(None).cast("string")
            )
        )

        with LOCK:

            (
                DeltaTable.forName(
                    self.spark, self.table
                )
                .alias("target")
                .merge(
                    source.alias("source"),
                    """
                    target.delivery_id = source.delivery_id
                    AND target.mode = source.mode
                    AND target.kind = source.kind
                    """
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

        return list(records.keys())

    def pending(self, limit=500):
        """Retrieve pending events in creation order."""

        return [
            row.asDict()
            for row in (
                self.spark.table(self.table)
                .filter(self.scope())
                .filter(F.col("status") == "PENDING")
                .orderBy("created_at", "delivery_id")
                .limit(

... [*** WARNING: max output size exceeded, skipping output. ***] ...

expire(spark):
    """Deactivate expired non-pinned subscriptions."""

    DeltaTable.forName(
        spark, SUBSCRIPTIONS
    ).update(
        condition=(
            (~F.col("pinned"))
            & F.col("active")
            & (
                F.col("lease_until").isNull()
                |
                (
                    F.col("lease_until")
                    <= F.current_timestamp()
                )
            )
        ),
        set={"active": F.lit(False)}
    )


# ============================================================
# DAILY NSE REGISTRY REFRESH
# ============================================================

def refresh(spark, force=False):
    """Refresh official NSE registry using Azure Delta tables."""

    from datetime import datetime
    from zoneinfo import ZoneInfo
    from .nse import download, rows, EQUITIES, NIFTY
    from pyspark.sql.types import (
        StructType, StructField, StringType,
        BooleanType, ArrayType
    )

    today = datetime.now(
        ZoneInfo("Asia/Kolkata")
    ).date().isoformat()

    refresh_table = "fintel.metadata.registry_refresh"

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {refresh_table} (
            refresh_date STRING,
            company_count BIGINT,
            nifty_count BIGINT,
            refreshed_at TIMESTAMP
        )
        USING DELTA
    """)

    # Skip if today's successful refresh already exists.

    if not force:

        completed = (
            spark.table(refresh_table)
            .filter(F.col("refresh_date") == today)
            .limit(1)
            .count()
        )

        if completed:
            print("Registry already refreshed today")
            return True

    # ========================================================
    # DOWNLOAD REAL NSE DATA
    # ========================================================

    try:

        equities = rows(download(EQUITIES))

        nifty = rows(download(NIFTY))

        nifty_symbols = {
            row["SYMBOL"]
            for row in nifty
            if row.get("SYMBOL")
        }

        records = [
            (
                row["SYMBOL"],
                row["NAME OF COMPANY"],
                row.get("ISIN NUMBER"),
                row["SYMBOL"] in nifty_symbols,
                [
                    row["SYMBOL"],
                    row["NAME OF COMPANY"]
                ],
                True
            )
            for row in equities
            if row.get("SYMBOL")
            and row.get("NAME OF COMPANY")
        ]

        symbols = {row[0] for row in records}

        # Validate downloads before modifying Delta tables.

        if len(records) < 500:
            raise ValueError("Incomplete NSE equity registry")

        if len(nifty_symbols) != 50:
            raise ValueError("Incomplete NIFTY 50 registry")

        if len(symbols) != len(records):
            raise ValueError("Duplicate company symbols")

        if not nifty_symbols.issubset(symbols):
            raise ValueError("Missing NIFTY companies")

    except Exception as error:

        existing = (
            spark.table(SECURITIES)
            .filter(F.col("listed"))
            .limit(1)
            .count()
        )

        if not existing:
            raise

        print("WARNING: Registry download or validation failed")
        print("Reason:", str(error))
        print("Previous registry retained")

        return False

    print("Downloaded NSE companies:", len(records))
    print("Downloaded NIFTY companies:", len(nifty_symbols))

    # ========================================================
    # CREATE VALIDATED SPARK DATAFRAME
    # ========================================================

    schema = StructType([
        StructField("symbol", StringType(), False),
        StructField("name", StringType(), False),
        StructField("isin", StringType(), True),
        StructField("nifty50", BooleanType(), False),
        StructField(
            "aliases",
            ArrayType(StringType()),
            False
        ),
        StructField("listed", BooleanType(), False)
    ])

    registry = (
        spark.createDataFrame(records, schema)
        .withColumn("updated_at", F.current_timestamp())
    )

    # ========================================================
    # UPDATE COMPANY REGISTRY
    # ========================================================

    (
        DeltaTable.forName(spark, SECURITIES)
        .alias("target")
        .merge(
            registry.alias("source"),
            "target.symbol = source.symbol"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceUpdate(
            set={
                "listed": "false",
                "nifty50": "false",
                "updated_at": "current_timestamp()"
            }
        )
        .execute()
    )

    # ========================================================
    # UPDATE DEFAULT NIFTY SUBSCRIPTIONS
    # ========================================================

    pinned = (
        registry
        .filter(F.col("nifty50"))
        .select("symbol")
        .withColumn("pinned", F.lit(True))
        .withColumn("active", F.lit(True))
        .withColumn(
            "requested_at",
            F.current_timestamp()
        )
        .withColumn(
            "lease_until",
            F.lit(None).cast("timestamp")
        )
    )

    (
        DeltaTable.forName(spark, SUBSCRIPTIONS)
        .alias("target")
        .merge(
            pinned.alias("source"),
            "target.symbol = source.symbol"
        )
        .whenMatchedUpdate(
            set={
                "pinned": "true",
                "active": "true"
            }
        )
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceUpdate(
            condition="target.pinned = true",
            set={"pinned": "false"}
        )
        .execute()
    )

    # ========================================================
    # RECORD SUCCESSFUL REFRESH IN AZURE
    # ========================================================

    refresh_record = (
        spark.createDataFrame(
            [
                (
                    today,
                    len(records),
                    len(nifty_symbols)
                )
            ],
            """
            refresh_date STRING,
            company_count LONG,
            nifty_count LONG
            """
        )
        .withColumn(
            "refreshed_at",
            F.current_timestamp()
        )
    )

    (
        DeltaTable.forName(spark, refresh_table)
        .alias("target")
        .merge(
            refresh_record.alias("source"),
            "target.refresh_date = source.refresh_date"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("SUCCESS: OFFICIAL NSE REGISTRY REFRESHED")
    print("SUCCESS: NIFTY SUBSCRIPTIONS UPDATED")

    return True


============================================================
common/spark.py
============================================================
import os,uuid
from pyspark.sql import SparkSession
from .settings import DATA,table_name

def session():
    s=SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    s.conf.set('spark.sql.session.timeZone','UTC')
    s.conf.set('spark.sql.shuffle.partitions',os.getenv('SPARK_SHUFFLE_PARTITIONS','4'))
    return s

def ensure(s,path,schema):
    if not s.catalog.tableExists(table_name(path)):
        s.createDataFrame([],schema).write.format('delta').mode('ignore').saveAsTable(table_name(path))

def lineage(name):
    p=DATA/'checkpoints'/name/'fintel-lineage'
    p.parent.mkdir(parents=True,exist_ok=True)
    if not p.exists(): p.write_text(uuid.uuid4().hex)
    return p.read_text().strip()

def delta_sink(df,name,path,trigger=None):
    return (df.writeStream.format('delta').queryName(name).outputMode('append')
        .option('checkpointLocation',str(DATA/'checkpoints'/name))
        .trigger(availableNow=True).toTable(table_name(path)))


============================================================
common/settings.py
============================================================
import os
import logging
from pathlib import Path
from datetime import datetime, time, timezone
from zoneinfo import ZoneInfo
from dotenv import load_dotenv

ROOT=Path(__file__).resolve().parents[2]
load_dotenv(ROOT/'.env.v6')
def flag(key,default=False):
    return os.getenv(key,str(default)).strip().lower() in ('1','true','yes','on')
LIVE=flag('LIVE_TICK')
MODE='live' if LIVE else 'sim'
IST=ZoneInfo('Asia/Kolkata')
DATA=Path(os.getenv('FINTEL_V6_DATA','/Volumes/fintel/metadata/checkpoints/fintel_v6')).resolve()/MODE
DATA.mkdir(parents=True,exist_ok=True)
BROKER=os.getenv('KAFKA_BROKER','')
# Exact spec names for live; isolated simulation topics.
STOCK_TOPIC='market-ticks' if LIVE else 'market-ticks-sim'
NEWS_TOPIC='raw-news-events' if LIVE else 'raw-news-events-sim'
SCHEMA='fintel_v6_'+MODE
DSN=os.getenv('DATABASE_URL','')
RUN=os.getenv('FINTEL_RUN_ID','manual')
PARTITIONS=int(os.getenv('KAFKA_PARTITIONS','3'))
ACTIVE_LIMIT=int(os.getenv('ACTIVE_LIMIT','55'))
NEWS_INTERVAL=600
TICK_INTERVAL=.1
SILVER_LIMIT_MS=2000
def now():
    return datetime.now(timezone.utc)
def parse_time(value):
    t=datetime.fromisoformat(str(value).replace('Z','+00:00'))
    if t.tzinfo is None: raise ValueError('timezone required')
    return t.astimezone(timezone.utc)
def session_open(t):
    t=t.astimezone(IST)
    return t.weekday()<5 and t.date().isoformat() not in os.getenv('NSE_HOLIDAYS','').split(',') and time(9,15)<=t.time()<time(15,30)
def log_setup():
    class Formatter(logging.Formatter):
        def formatTime(self,record,datefmt=None):
            return datetime.fromtimestamp(record.created,IST).isoformat(timespec='milliseconds')
    h=logging.StreamHandler()
    h.setFormatter(Formatter('%(asctime)s %(levelname)s %(name)s %(message)s'))
    logging.basicConfig(level=logging.INFO,handlers=[h],force=True)

CATALOG=os.getenv('FINTEL_CATALOG','fintel')
def table_name(path):
    path=Path(path)
    return f"{CATALOG}.{path.parent.name}.{MODE}_{path.name}"
def kafka_options(spark=False):
    protocol=os.getenv('KAFKA_SECURITY_PROTOCOL','SASL_SSL')
    mechanism=os.getenv('KAFKA_SASL_MECHANISM','PLAIN')
    user=os.getenv('KAFKA_USERNAME','')
    password=os.getenv('KAFKA_PASSWORD','')
    if spark:
        import json
        opts={'kafka.security.protocol':protocol}
        if protocol.startswith('SASL'):
            opts.update({'kafka.sasl.mechanism':mechanism,'kafka.sasl.jaas.config':'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username='+json.dumps(user)+' password='+json.dumps(password)+';'})
        return opts
    opts={'security_protocol':protocol}
    if protocol.startswith('SASL'): opts.update(sasl_mechanism=mechanism,sasl_plain_username=user,sasl_plain_password=password)
    return opts


============================================================
bronze/job.py
============================================================
from pyspark.sql import functions as F
from ..common.settings import BROKER,DATA,kafka_options,STOCK_TOPIC,NEWS_TOPIC
from ..common.spark import ensure,delta_sink
import os
def start(spark,kind):
    topic=STOCK_TOPIC if kind=='stock' else NEWS_TOPIC
    cap=os.getenv('STOCK_MAX_OFFSETS','1000') if kind=='stock' else os.getenv('NEWS_MAX_OFFSETS','16')
    raw=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',os.environ['KAFKA_BROKER']).options(**kafka_options(spark=True)).option('subscribe',topic)
        .option('startingOffsets','earliest').option('failOnDataLoss','true').option('maxOffsetsPerTrigger',cap).load()
        .select('topic','partition','offset',F.col('timestamp').alias('kafka_timestamp'),
                F.col('key').cast('string').alias('kafka_key'),F.col('value').cast('string').alias('raw_payload'),
                F.current_timestamp().alias('bronze_ingested_at')))
    raw=raw.filter(
        ~F.coalesce(
            F.get_json_object(F.col('raw_payload'), '$.test') == 'true',
            F.lit(False)
        )
    )
    path=DATA/'bronze'/kind
    ensure(spark,path,raw.schema)
    return delta_sink(raw,'bronze_'+kind,path)


============================================================
silver/stock.py
============================================================
from ..common.settings import table_name
from pyspark.sql import functions as F
from ..common.settings import DATA,MODE
from ..common.spark import delta_sink,ensure
SCHEMA='kind string,symbol string,event_id string,price double,volume double,volume_kind string,event_time string,fetched_at string,source string,timestamp_quality string,mode string,control boolean,snapshot boolean'
def build(raw):
    d=raw.withColumn('d',F.from_json('raw_payload',SCHEMA)).select('topic','partition','offset','bronze_ingested_at','raw_payload','d.*')
    d=d.withColumn('event_time',F.to_timestamp('event_time')).withColumn('fetched_at',F.to_timestamp('fetched_at'))
    valid=(F.col('event_id').isNotNull() & F.col('symbol').isNotNull() & F.col('event_time').isNotNull() &
        F.col('fetched_at').isNotNull() & ((F.col('control')==True) | ((F.col('mode')==MODE)&(F.col('price')>0)&~F.isnan('price')&(F.col('price')<float('inf')))))
    return d.withColumn('valid',F.coalesce(valid,F.lit(False)))
def start(s):
    d=build(s.readStream.format('delta').table(table_name(DATA/'bronze'/'stock')))
    good=(d.where('valid').withWatermark('event_time','10 minutes').dropDuplicatesWithinWatermark(['event_id'])
          .drop('raw_payload','valid').withColumn('silver_processed_at',F.current_timestamp()))
    bad=d.where('NOT valid')
    gp=DATA/'silver'/'stock'; bp=DATA/'silver'/'stock_rejected'
    ensure(s,gp,good.schema); ensure(s,bp,bad.schema)
    return [delta_sink(good,'silver_stock',gp),delta_sink(bad,'silver_stock_rejected',bp,'30 seconds')]


============================================================
silver/databricks_adapter.py
============================================================

import os
import time
 
# Configure the streaming worker independently of the notebook
 
os.environ["LIVE_TICK"] = "true"
os.environ["FINTEL_CATALOG"] = "fintel"
 
os.environ["FINTEL_V6_DATA"] = (
    "/Volumes/fintel/metadata/checkpoints/fintel_v6"
)
 
os.environ["FINTEL_SPOOL_DIR"] = "/tmp/fintel-spool"
 
MODEL_CACHE = "/Volumes/fintel/metadata/models/huggingface"
 
os.environ["HF_HOME"] = MODEL_CACHE
os.environ["HF_HUB_CACHE"] = MODEL_CACHE
os.environ["SENTENCE_TRANSFORMERS_HOME"] = MODEL_CACHE
 
os.environ["NLP_CPU_THREADS"] = "4"
os.environ["NLP_MAX_TOKENS"] = "128"
os.environ["TOKENIZERS_PARALLELISM"] = "false"
os.environ["FINBERT_PANDAS_UDF"] = "false"
 
os.environ["SEMANTIC_DEDUP_ENABLED"] = "true"
os.environ["SEMANTIC_AUTO_DISABLE"] = "false"
os.environ["SEMANTIC_THRESHOLD"] = "0.90"
 
# Maintain processing state within the streaming worker
 
_processor = None
_registry_cache = None
_registry_loaded_at = 0
 
 
def process_batch(batch_df, batch_id):
 
    global _processor
    global _registry_cache
    global _registry_loaded_at
 
    # Use the Spark session belonging to the micro-batch
 
    session = batch_df.sparkSession
 
    from fintel_v6.silver import news
 
    # Retrieve and cache actual Delta registry records
 
    def registry_query(statement, args=()):
 
        global _registry_cache
        global _registry_loaded_at
 
        normalized = " ".join(statement.lower().split())
 
        if normalized == (
            "select symbol,aliases from securities where listed"
        ):
 
            if (
                _registry_cache is None
                or time.monotonic() - _registry_loaded_at > 60
            ):
 
                _registry_cache = [
                    row.asDict()
                    for row in session.table(
                        "fintel.metadata.securities"
                    )
                    .where("listed = true")
                    .select("symbol", "aliases")
                    .collect()
                ]
 
                _registry_loaded_at = time.monotonic()
 
            return _registry_cache
 
        raise RuntimeError(
            "Unsupported database query in demo mode: "
            + statement
        )
 
    news.query = registry_query
 
    # Initialize existing Silver processing logic once
    # per streaming worker and reuse its NLP models.
 
    if _processor is None:
 
        _processor = news.prepare(
            session,
            benchmark=True
        )
 
    # Execute the original Silver processing function
 
    _processor(batch_df, batch_id)


============================================================
gold/job.py
============================================================
from ..common.settings import table_name
"""Two independent watermarked window aggregations, then a true stream-stream join.
Avoid raw tick x article multiplication, which biases counts and sentiment.
"""
from pyspark.sql import functions as F
from ..common.settings import DATA
from ..common.spark import ensure,delta_sink
def market_windows(stream):
    return (stream.withWatermark('event_time','10 minutes')
        .groupBy('symbol',F.window('event_time','5 minutes','1 minute').alias('w'))
        .agg(F.min_by('price','event_time').alias('open'),F.max_by('price','event_time').alias('close'),
             F.max('price').alias('high'),F.min('price').alias('low'),F.count('price').alias('tick_count'),
             F.sum(F.when(F.col('volume_kind')=='trade',F.col('volume'))).alias('volume'),
             F.stddev_pop('price').alias('volatility'))
        .select('symbol',F.col('w.start').alias('window_start'),F.col('w.end').alias('window_end'),
            'open','high','low','close','tick_count','volume','volatility'))
def news_windows(stream):
    # Historical discovery/backfill is preserved in Silver/serving, not injected into live windows.
    d=stream.where("outcome='CLOCK' OR (outcome='CANONICAL' AND NOT historical)")
    return (d.withWatermark('published_at','10 minutes')
        .groupBy('symbol',F.window('published_at','5 minutes','1 minute').alias('w'))
        .agg(F.count('score').alias('news_count'),F.avg('score').alias('avg_sentiment'),
             *[F.sum(F.when(F.col('sentiment')==label,1).otherwise(0)).cast('long').alias(label+'_count') for label in ('positive','negative','neutral')])
        .select('symbol',F.col('w.start').alias('window_start'),F.col('w.end').alias('window_end'),
            'news_count','avg_sentiment','positive_count','negative_count','neutral_count'))
def joined(stock,news):
    a=stock.withWatermark('window_end','10 minutes').alias('s')
    b=news.withWatermark('window_end','10 minutes').alias('n')
    # Both inputs are streaming Delta sources. Equality includes event-time
    # watermark columns so Spark can evict the join state.
    return (a.join(b,(F.col('s.symbol')==F.col('n.symbol'))&(F.col('s.window_start')==F.col('n.window_start'))&
             (F.col('s.window_end')==F.col('n.window_end')),'inner')
        .select('s.*','n.news_count','n.avg_sentiment','n.positive_count','n.negative_count','n.neutral_count')
        .withColumn('price_change_pct',F.when(F.col('open')>0,100*(F.col('close')/F.col('open')-1))))
def start(s):
    stock=market_windows(s.readStream.format('delta').table(table_name(DATA/'silver'/'stock')))
    news=news_windows(s.readStream.format('delta').table(table_name(DATA/'silver'/'news')))
    sp=DATA/'gold'/'stock'; np=DATA/'gold'/'news'; jp=DATA/'gold'/'joined'
    ensure(s,sp,stock.schema); ensure(s,np,news.schema)
    result=[delta_sink(stock,'gold_stock',sp,'5 seconds'),delta_sink(news,'gold_news',np,'5 seconds')]
    join=joined(s.readStream.format('delta').table(table_name(sp)),s.readStream.format('delta').table(table_name(np)))
    ensure(s,jp,join.schema)
    result.append(delta_sink(join,'gold_join',jp,'5 seconds'))
    return result


============================================================
audit/log.py
============================================================
"""Durable local audit spool; PostgreSQL mirror is asynchronous and idempotent."""
import os
from pathlib import Path
import json, logging, sqlite3, time, uuid, threading
from datetime import datetime
from psycopg.types.json import Jsonb
from ..common.settings import DATA,RUN,now
from ..common.db import connect
LOG=logging.getLogger(__name__)
SPOOL=Path(os.getenv('FINTEL_SPOOL_DIR','/tmp/fintel-spool')); SPOOL.mkdir(parents=True,exist_ok=True)
PATH=SPOOL/'audit.sqlite'
def db():
    c=sqlite3.connect(PATH,timeout=10)
    c.execute('PRAGMA journal_mode=WAL')
    c.execute('CREATE TABLE IF NOT EXISTS pending(id TEXT PRIMARY KEY,payload TEXT NOT NULL)')
    return c
def record(stage,query_id,batch_id,start,started_perf,status='SUCCESS',input_count=None,output_count=None,**details):
    elapsed=(time.perf_counter()-started_perf)*1000
    attempt=uuid.uuid4().hex
    payload=dict(run_id=RUN,query_id=str(query_id),batch_id=int(batch_id),attempt_id=attempt,stage=stage,status=status,
        started_at=start.isoformat(),completed_at=now().isoformat(),duration_ms=elapsed,input_count=input_count,output_count=output_count,
        exact_duplicates=details.pop('exact_duplicates',None),semantic_duplicates=details.pop('semantic_duplicates',None),
        rejected_count=details.pop('rejected_count',None),late_records=details.pop('late_records',None),
        watermark_dropped=details.pop('watermark_dropped',None),details=details)
    with db() as c:
        c.execute('INSERT INTO pending VALUES(?,?)',(attempt,json.dumps(payload,default=str)))
    LOG.info('========== %s | %s | batch=%s input=%s output=%s duration=%.1fms %s ==========',stage.upper(),status,batch_id,input_count,output_count,elapsed,details)
    return elapsed
def drain():
    with db() as c:
        rows=c.execute('SELECT id,payload FROM pending LIMIT 200').fetchall()
    if not rows: return 0
    values=[]
    cols=('run_id','query_id','batch_id','attempt_id','stage','status','started_at','completed_at','duration_ms','input_count','output_count','exact_duplicates','semantic_duplicates','rejected_count','late_records','watermark_dropped','details')
    for ident,raw in rows:
        d=json.loads(raw)
        values.append(tuple(Jsonb(d[k]) if k=='details' else d[k] for k in cols))
    with connect() as c:
        with c.cursor() as cur:
            cur.executemany('INSERT INTO batch_audit ('+','.join(cols)+') VALUES ('+','.join(['%s']*len(cols))+') ON CONFLICT DO NOTHING',values)
    with db() as c:
        c.executemany('DELETE FROM pending WHERE id=?',[(r[0],) for r in rows])
    return len(rows)
def loop(stop):
    while not stop.is_set():
        try: drain()
        except Exception as exc: LOG.warning('Audit spool pending: %s',type(exc).__name__)
        stop.wait(1)


============================================================
common/producer_state.py
============================================================

"""Persistent Azure provider status and producer audit."""

import json
import uuid
import threading

from pyspark.sql import functions as F
from delta.tables import DeltaTable

STATUS_TABLE = "fintel.metadata.provider_status"
AUDIT_TABLE = "fintel.audit.producer_events"

LOCK = threading.RLock()


def write_status(spark, mode, kind, records):

    if not records:
        return 0

    unique = {}

    for record in records:

        unique[record["symbol"]] = (
            mode,
            record["symbol"],
            kind,
            record["status"],
            str(record.get("detail", ""))[:2000]
        )

    source = spark.createDataFrame(
        list(unique.values()),
        """
        mode STRING,
        symbol STRING,
        kind STRING,
        status STRING,
        detail STRING
        """
    ).withColumn(
        "updated_at",
        F.current_timestamp()
    )

    with LOCK:

        (
            DeltaTable.forName(
                spark, STATUS_TABLE
            )
            .alias("target")
            .merge(
                source.alias("source"),
                """
                target.mode = source.mode
                AND target.symbol = source.symbol
                AND target.kind = source.kind
                """
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    return len(unique)


def write_audit(
    spark,
    run_id,
    mode,
    kind,
    stage,
    status,
    input_count=0,
    output_count=0,
    pending_count=0,
    duration_ms=0.0,
    details=None
):

    source = spark.createDataFrame(
        [(
            uuid.uuid4().hex,
            str(run_id),
            mode,
            kind,
            stage,
            status,
            int(input_count),
            int(output_count),
            int(pending_count),
            float(duration_ms),
            json.dumps(details or {}, default=str)
        )],
        """
        audit_id STRING,
        run_id STRING,
        mode STRING,
        kind STRING,
        stage STRING,
        status STRING,
        input_count LONG,
        output_count LONG,
        pending_count LONG,
        duration_ms DOUBLE,
        details STRING
        """
    ).withColumn(
        "recorded_at",
        F.current_timestamp()
    )

    with LOCK:

        source.write.mode("append").saveAsTable(
            AUDIT_TABLE
        )


SUCCESS: PIPELINE SOURCE EXTRACTED
