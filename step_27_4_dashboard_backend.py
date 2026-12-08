# STEP 27.4 - FINTEL DASHBOARD SERVING LAYER
# Run as a single Python cell in Azure Databricks.
spark.conf.set('spark.sql.session.timeZone', 'UTC')
spark.sql('CREATE SCHEMA IF NOT EXISTS fintel.dashboard')
views = {
'classified_news': '''SELECT article_id,symbol,headline,publisher,url,published_at,fetched_at,fetched_at AS discovered_at,silver_processed_at AS available_at,silver_processed_at AS processed_at,silver_processed_at AS silver_projected_at,sentiment,score,positive,negative,neutral,historical,model FROM fintel.silver.live_news WHERE outcome='CANONICAL' AND NOT coalesce(control,false)''',
'market_samples': '''SELECT symbol,event_id,date_trunc('SECOND',event_time) AS sample_at,event_time,fetched_at,silver_processed_at AS processed_at,price,volume,source,timestamp_quality FROM fintel.silver.live_stock WHERE mode='live' AND NOT coalesce(control,false) AND price>0''',
'latest_market': '''SELECT symbol,price,event_time,fetched_at,processed_at,source,timestamp_quality FROM (SELECT *,row_number() OVER(PARTITION BY symbol ORDER BY event_time DESC,processed_at DESC,event_id DESC) AS rn FROM fintel.dashboard.market_samples) WHERE rn=1''',
'market_bars': '''SELECT symbol,date_trunc('MINUTE',event_time) AS bar_start,date_trunc('MINUTE',event_time)+INTERVAL 1 MINUTE AS bar_end,min_by(price,event_time) AS open,max(price) AS high,min(price) AS low,max_by(price,event_time) AS close,count(*) AS tick_count,max(event_time) AS last_event_time FROM fintel.dashboard.market_samples GROUP BY symbol,date_trunc('MINUTE',event_time)''',
'gold_stock': 'SELECT * FROM fintel.gold.live_stock',
'gold_news': 'SELECT * FROM fintel.gold.live_news',
'gold_join': 'SELECT * FROM fintel.gold.live_joined',
'securities': 'SELECT * FROM fintel.metadata.securities WHERE listed=true',
'subscriptions': 'SELECT * FROM fintel.metadata.active_subscriptions',
'reference_prices': 'SELECT * FROM fintel.metadata.reference_prices',
'provider_status': "SELECT * FROM fintel.metadata.provider_status WHERE mode='live'",
'pipeline_runs': '''SELECT run_id,status,recorded_at AS completed_at,timestamp_millis(unix_millis(recorded_at)-CAST(coalesce(duration_ms,0) AS BIGINT)) AS started_at,duration_ms,details FROM fintel.audit.producer_events WHERE mode='live' AND stage='end_to_end' ''',
'alerts': '''WITH movement AS (
 SELECT symbol,min_by(price,event_time) AS first_price,max_by(price,event_time) AS last_price,max(event_time) AS price_time,count(*) AS observation_count
 FROM fintel.dashboard.market_samples WHERE event_time>=current_timestamp()-INTERVAL 5 MINUTES AND event_time<=current_timestamp() GROUP BY symbol HAVING count(DISTINCT event_time)>=2
), changes AS (SELECT *,100.0*(last_price/nullif(first_price,0)-1) AS change_pct FROM movement), matched AS (
 SELECT m.*,n.headline,n.url,n.sentiment,n.published_at,row_number() OVER(PARTITION BY m.symbol ORDER BY n.published_at DESC NULLS LAST) AS rn
 FROM changes m LEFT JOIN fintel.dashboard.classified_news n ON m.symbol=n.symbol AND n.published_at BETWEEN m.price_time-INTERVAL 24 HOURS AND m.price_time AND n.available_at<=m.price_time WHERE abs(m.change_pct)>=0.1
) SELECT symbol,change_pct,last_price,price_time,headline,url,sentiment,published_at FROM matched WHERE rn=1''',
'provisional_stock': '''WITH bounds AS (SELECT explode(sequence(date_trunc('MINUTE',current_timestamp())-INTERVAL 14 MINUTES,date_trunc('MINUTE',current_timestamp())+INTERVAL 1 MINUTE,INTERVAL 1 MINUTE)) AS window_end)
 SELECT m.symbol,b.window_end-INTERVAL 5 MINUTES AS window_start,b.window_end,min_by(m.price,m.event_time) AS open,max(m.price) AS high,min(m.price) AS low,max_by(m.price,m.event_time) AS close,count(*) AS tick_count
 FROM fintel.dashboard.market_samples m CROSS JOIN bounds b WHERE m.event_time>=b.window_end-INTERVAL 5 MINUTES AND m.event_time<b.window_end AND m.event_time<=current_timestamp() GROUP BY m.symbol,b.window_end''',
'integrated_windows': '''WITH provisional_news AS (
 SELECT p.symbol,p.window_start,p.window_end,count(n.article_id) AS news_count,avg(n.score) AS avg_sentiment FROM fintel.dashboard.provisional_stock p LEFT JOIN fintel.dashboard.classified_news n ON p.symbol=n.symbol AND n.published_at>=p.window_start AND n.published_at<p.window_end AND n.available_at<=current_timestamp() AND n.published_at<=current_timestamp() AND NOT coalesce(n.historical,true) GROUP BY p.symbol,p.window_start,p.window_end
), provisional AS (
 SELECT p.symbol,p.window_start,p.window_end,p.open,p.high,p.low,p.close,p.tick_count,100.0*(p.close/nullif(p.open,0)-1) AS change_pct,n.news_count,n.avg_sentiment,CASE WHEN p.window_end>current_timestamp() THEN 'In progress' ELSE 'Provisional' END AS state
 FROM fintel.dashboard.provisional_stock p JOIN provisional_news n ON p.symbol=n.symbol AND p.window_start=n.window_start AND p.window_end=n.window_end LEFT ANTI JOIN fintel.gold.live_stock g ON p.symbol=g.symbol AND p.window_start=g.window_start AND p.window_end=g.window_end
), finalized AS (
 SELECT g.symbol,g.window_start,g.window_end,g.open,g.high,g.low,g.close,g.tick_count,100.0*(g.close/nullif(g.open,0)-1) AS change_pct,j.news_count,j.avg_sentiment,'Finalized' AS state FROM fintel.gold.live_stock g LEFT JOIN fintel.gold.live_joined j ON g.symbol=j.symbol AND g.window_start=j.window_start AND g.window_end=j.window_end
) SELECT * FROM finalized UNION ALL SELECT * FROM provisional'''
}
print('='*60)
print('CREATING FINTEL DASHBOARD BACKEND')
print('='*60)
for name, sql in views.items():
    spark.sql(f'CREATE OR REPLACE VIEW fintel.dashboard.{name} AS {sql}')
    print(f'SUCCESS: {name}')

# Persistent microbatch audit structure (populated in a later step).
spark.sql('''CREATE TABLE IF NOT EXISTS fintel.audit.batch_audit (
 audit_id STRING,run_id STRING,query_id STRING,batch_id BIGINT,stage STRING,status STRING,input_count BIGINT,output_count BIGINT,exact_duplicates BIGINT,semantic_duplicates BIGINT,rejected_count BIGINT,late_records BIGINT,watermark_dropped BIGINT,started_at TIMESTAMP,completed_at TIMESTAMP,duration_ms DOUBLE,details STRING
) USING DELTA''')
print('SUCCESS: Persistent batch audit table created')

# App service principal permissions.
APP_PRINCIPAL='fdd95896-00eb-4b21-b90d-52ef7e94e743'
spark.sql(f'GRANT USE SCHEMA ON SCHEMA fintel.dashboard TO `{APP_PRINCIPAL}`')
spark.sql(f'GRANT SELECT ON SCHEMA fintel.dashboard TO `{APP_PRINCIPAL}`')
print('SUCCESS: Dashboard read permissions granted')

# Essential verification.
print('\n=== DASHBOARD DATA AVAILABILITY ===')
for name in ['classified_news','market_samples','latest_market','gold_stock','gold_news','gold_join','securities','integrated_windows','alerts']:
    print(f'{name}: {spark.table(f"fintel.dashboard.{name}").count()} records')
print('\n'+'='*60)
print('SUCCESS: DASHBOARD SERVING LAYER CREATED')
print('='*60)
