# Databricks notebook cell: run on existing all-purpose compute after stopping old runs.
import os, sys, time, uuid, json, threading, queue, traceback
from pathlib import Path
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql import functions as F
ROOT = Path('/Workspace/Users/abiramijayaraman05@gmail.com/FinTel_Databricks')
sys.path.insert(0, str(ROOT))
RUN_ID = uuid.uuid4().hex
os.environ.update({'LIVE_TICK':'true','FINTEL_CATALOG':'fintel',
 'FINTEL_V6_DATA':'/Volumes/fintel/metadata/checkpoints/fintel_v6',
 'KAFKA_BROKER':'evh-fintel-dev.servicebus.windows.net:9093','KAFKA_SECURITY_PROTOCOL':'SASL_SSL',
 'KAFKA_SASL_MECHANISM':'PLAIN','KAFKA_USERNAME':'$ConnectionString',
 'FINTEL_RUN_ID':RUN_ID,'ACTIVE_LIMIT':'55','NEWS_MAX_OFFSETS':'100','STOCK_MAX_OFFSETS':'1000',
 'HF_HOME':'/Volumes/fintel/metadata/models/huggingface','NLP_CPU_THREADS':'4',
 'NLP_MAX_TOKENS':'128','TOKENIZERS_PARALLELISM':'false','SEMANTIC_DEDUP_ENABLED':'true',
 'SEMANTIC_AUTO_DISABLE':'false','FINBERT_PANDAS_UDF':'false'})
os.environ['KAFKA_PASSWORD']=dbutils.secrets.get(scope='fintel-secrets',key='eventhubs-connection-string')
assert not spark.streams.active, 'Stop existing streams first'
spark.conf.set('spark.sql.session.timeZone','UTC')
# Require a clean Python session so imported DATA constants cannot be stale.
if 'fintel_v6.common.settings' in sys.modules:
    cached = sys.modules['fintel_v6.common.settings']
    expected = Path(os.environ['FINTEL_V6_DATA']) / 'live'
    if cached.DATA != expected or cached.MODE != 'live':
        raise RuntimeError('Stale settings: restart Python in a separate cell, then run this corrected file.')
from fintel_v6.common import settings, spark as su, nse_delta
from fintel_v6.common import producer_databricks as pd
from fintel_v6.common.producer_state import write_audit
from fintel_v6.bronze import job as bronze
from fintel_v6.silver import stock, databricks_adapter
from fintel_v6.gold import job as gold
# Preserve the actual prior checkpoint root, including the mode suffix added by settings.py.
CP=settings.DATA/'checkpoints'
assert settings.MODE=='live'
assert CP == Path('/Volumes/fintel/metadata/checkpoints/fintel_v6/live/checkpoints'), str(CP)
for name in ['bronze_news','bronze_stock','silver_stock','silver_news','gold_stock','gold_news','gold_join']:
    assert (CP/name/'metadata').exists(), f'Existing checkpoint not found: {CP/name}; do not create a new one accidentally'
print('Reusing checkpoints:',CP)
# Preserve state-store configuration; do not change shuffle partition count.
# Runtime-only sink override; original source files remain untouched.
def continuous_sink(df,name,path,trigger=None):
    return (df.writeStream.format('delta').queryName(name).outputMode('append')
            .option('checkpointLocation',str(CP/name)).trigger(processingTime='5 seconds')
            .toTable(settings.table_name(path)))
su.delta_sink=bronze.delta_sink=stock.delta_sink=gold.delta_sink=continuous_sink
# Durable trigger metrics, independent of the legacy PostgreSQL audit spool.
AUDIT='fintel.audit.continuous_batch_metrics'
spark.sql(f'''CREATE TABLE IF NOT EXISTS {AUDIT} (run_id STRING, query_id STRING, query_run_id STRING,
 batch_id BIGINT, stage STRING, status STRING, started_at STRING, duration_ms BIGINT,
 input_count BIGINT, output_count BIGINT, watermark_dropped BIGINT, sla_status STRING, details STRING) USING DELTA''')
metrics=queue.Queue(maxsize=10000)
class Progress(StreamingQueryListener):
    def onQueryStarted(self,event): print('STARTED',event.name,event.id)
    def onQueryIdle(self,event): pass
    def onQueryTerminated(self,event): print('TERMINATED',event.id,event.exception)
    def onQueryProgress(self,event):
        p=json.loads(event.progress.json)
        n=int(p.get('numInputRows',0)); d=int(p.get('durationMs',{}).get('triggerExecution',0))
        name=p.get('name',''); out=p.get('sink',{}).get('numOutputRows',-1)
        sla=('MET' if d<2000 else 'MISSED') if n and name in ('silver_news','silver_stock') else 'NOT_APPLICABLE'
        metrics.put((RUN_ID,p['id'],p['runId'],int(p['batchId']),name,'SUCCESS',p['timestamp'],d,n,int(out) if out is not None and out>=0 else None,sum(int(x.get('numRowsDroppedByWatermark',0)) for x in p.get('stateOperators',[])),sla,json.dumps(p)))
listener=Progress()
def flush_metrics():
    rows=[]
    while len(rows)<1000:
        try: rows.append(metrics.get_nowait())
        except queue.Empty: break
    if rows:
        try: spark.createDataFrame(rows,spark.table(AUDIT).schema).write.mode('append').saveAsTable(AUDIT)
        except Exception:
            for row in rows: metrics.put_nowait(row)
            raise
# Publish each distinct actual observation once per producer lifetime, with stable outbox identity.
# No synthetic 100ms live ticks. The existing simulator is untouched.
class LiveProducer(pd.AutomaticProducer):
    def __init__(self,kind):
        super().__init__(spark,kind,mode='live',company_limit=None)
        self.emitted={}
    def ticker(self):
        self.stop.wait()  # actual observations are published by collect_fetches
    def schedule_fetches(self):
        if len(self.buffer)>5000 or self.outbox.pending_count()>10000: return
        super().schedule_fetches()
    def collect_fetches(self):
        super().collect_fetches()
        if self.kind!='stock': return
        with self.lock:
            for symbol,event in self.cache.items():
                identity=event['event_id']
                if self.emitted.get(symbol)==identity: continue
                payload=dict(event,publication_id=identity,snapshot=True,published_at=settings.now().isoformat())
                self.enqueue([payload]); self.emitted[symbol]=identity
    def emit_clock(self):
        # Existing watermark policy retained; clocks never masquerade as quotes.
        super().emit_clock()
# Reduce repeated metadata queries and polling pressure.
pd.SUBSCRIPTION_INTERVAL=10
pd.LIVE_POLL_SECONDS=30
pd.CLOCK_INTERVAL=30
# Backpressure check is throttled, not a Spark count on every loop.
original_schedule=LiveProducer.schedule_fetches
def schedule(self):
    if time.monotonic()-getattr(self,'_pending_checked',-1e9)>15:
        self._pending_size=self.outbox.pending_count(); self._pending_checked=time.monotonic()
    if len(self.buffer)<=5000 and self._pending_size<=10000:
        pd.AutomaticProducer.schedule_fetches(self)
LiveProducer.schedule_fetches=schedule
# Existing adapter imports settings in its worker; it uses the parent root by default.
# Force its worker configuration to match the checkpoint root used by the successful run.
# The news lineage must match the existing committed ledger; refuse mismatch rather than reset.
lineage=(CP/'silver_news'/'fintel-lineage')
if lineage.exists():
    qid=lineage.read_text().strip()
    assert spark.table('fintel.silver.live_news').where(F.col('query_id')==qid).limit(1).count(), 'Silver news lineage mismatch'
# Adapter source sets FINTEL_V6_DATA to parent root. Preserve its original worker lineage;
# do not change the adapter or news transaction identifiers.
queries=[]; producers=[]; pool=None; futures=[]
spark.streams.addListener(listener)
try:
    write_audit(spark,RUN_ID,'live','pipeline','end_to_end','RUNNING')
    for kind in ('news','stock'): queries.append(bronze.start(spark,kind))
    queries.extend(stock.start(spark))
    queries.append(spark.readStream.format('delta').option('maxFilesPerTrigger',2).table('fintel.bronze.live_news')
        .writeStream.queryName('silver_news').foreachBatch(databricks_adapter.process_batch)
        .option('checkpointLocation',str(CP/'silver_news')).trigger(processingTime='5 seconds').start())
    queries.extend(gold.start(spark))
    producers=[LiveProducer('news'),LiveProducer('stock')]
    pool=ThreadPoolExecutor(max_workers=2)
    futures=[pool.submit(p.run) for p in producers]
    print('CONTINUOUS PIPELINE STARTED',RUN_ID,'streams:',len(queries))
    last=0
    while True:
        for q in queries:
            if not q.isActive: raise RuntimeError(f'Stream stopped: {q.name}: {q.exception()}')
        for f in futures:
            if f.done(): f.result(); raise RuntimeError('Producer stopped unexpectedly')
        if time.monotonic()-last>=15:
            flush_metrics(); last=time.monotonic()
            print('RUNNING',datetime.now(timezone.utc).isoformat(),[(p.kind,len(p.fetched_companies),p.acknowledged) for p in producers])
        time.sleep(2)
except BaseException as exc:
    print('Pipeline stopping:',type(exc).__name__,str(exc))
    try: write_audit(spark,RUN_ID,'live','pipeline','end_to_end','FAILED' if isinstance(exc,Exception) else 'STOPPED',details=str(exc))
    except Exception: traceback.print_exc()
    raise
finally:
    for p in producers: p.stop.set()
    if pool: pool.shutdown(wait=True,cancel_futures=True)
    for q in queries:
        try: q.stop()
        except Exception: traceback.print_exc()
    spark.streams.removeListener(listener)
    flush_metrics()
