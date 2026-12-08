# Run in a Databricks notebook, then redeploy the existing app.
from pathlib import Path
import ast, shutil
root=Path('/Workspace/Users/abiramijayaraman05@gmail.com/FinTel_Databricks/dashboard_app')
backend=root/'dashboard_cloud.py'
ui=root/'dashboard_databricks.py'
b=backend.read_text(); u=ui.read_text()
marker='# FINTEL_FAST_V1'
if marker not in b:
    start=b.index('def query('); end=b.index('def subscribe(',start)
    b=b[:start]+'''# FINTEL_FAST_V1
import threading
@st.cache_resource
def _connection_state():
    return {'conn':None,'lock':threading.RLock()}

def _connect():
    cfg=Config()
    return sql.connect(server_hostname=cfg.host.removeprefix('https://').rstrip('/'),http_path='/sql/1.0/warehouses/'+os.environ['DATABRICKS_WAREHOUSE_ID'],credentials_provider=lambda:cfg.authenticate,session_configuration={'timezone':'UTC'})

def query(statement,args=()):
    statement=re.sub(r'\\b(FROM|JOIN)\\s+('+'|'.join(NAMES)+r'|batch_audit)\\b',lambda m:m[1]+' fintel.'+('audit' if m[2]=='batch_audit' else 'dashboard')+'.'+m[2],statement,flags=re.I)
    statement=re.sub(r'::(?:text|numeric|bigint)', '', statement).replace('%s','?')
    state=_connection_state()
    read=statement.lstrip().upper().startswith(('SELECT','WITH'))
    with state['lock']:
        for attempt in range(2 if read else 1):
            try:
                if state['conn'] is None: state['conn']=_connect()
                with state['conn'].cursor() as cur:
                    cur.execute(statement,tuple(args))
                    if not cur.description: return []
                    names=[c[0] for c in cur.description]
                    return [{k:(v.replace(tzinfo=timezone.utc) if isinstance(v,datetime) and v.tzinfo is None else v) for k,v in zip(names,row)} for row in cur.fetchall()]
            except Exception:
                try:
                    if state['conn'] is not None: state['conn'].close()
                except Exception: pass
                state['conn']=None
                if not read or attempt: raise

'''+b[end:]
    b=b.replace('def reaction_rows(symbol):','@st.cache_data(ttl=30,show_spinner=False,max_entries=128)\ndef reaction_rows(symbol):')
    b=b.replace('def provisional_window(symbol,at):','@st.cache_data(ttl=10,show_spinner=False,max_entries=128)\ndef provisional_window(symbol,at):')
    # Ignore volatile timestamp in cache key; query uses warehouse current time.
    b=b.replace('def provisional_window(symbol,at):','def provisional_window(symbol,_at):')
u=u.replace('@st.cache_data(ttl=2,show_spinner=False,max_entries=128)','@st.cache_data(ttl=10,show_spinner=False,max_entries=256)')
u=u.replace("interval='2s' if refresh else None","interval='10s' if refresh else None").replace("run_every='5s' if refresh else None","run_every='30s' if refresh else None")
# Stable chart query boundary, rounded DOWN so no requested observations are lost.
u=u.replace('cutoff=anchor-pd.Timedelta(hours=hours)','cutoff=anchor-pd.Timedelta(hours=hours)\n    query_cutoff=pd.Timestamp(cutoff).floor("10s").to_pydatetime()')
u=u.replace("cutoff.to_pydatetime() if hasattr(cutoff,'to_pydatetime') else cutoff",'query_cutoff').replace('cutoff.replace(microsecond=0)','query_cutoff')
# Separate slower news and audit refreshes from market price refresh.
u=u.replace('def fetched_news(sym=None):','@st.cache_data(ttl=30,show_spinner=False,max_entries=128)\ndef fetched_news(sym=None):') if '@st.cache_data(ttl=30,show_spinner=False,max_entries=128)\ndef fetched_news' not in u else u
for path,source in [(backend,b),(ui,u)]: ast.parse(source)
for path,source in [(backend,b),(ui,u)]:
    backup=path.with_name(path.name+'.before_fast_upgrade')
    if not backup.exists(): shutil.copyfile(path,backup)
    path.write_text(source,encoding='utf-8')
    print('UPDATED:',path.name)
print('SUCCESS: Redeploy fintel-dashboard from its existing source folder.')
