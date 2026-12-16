from pathlib import Path
import json,os,time,sqlite3,hashlib
import numpy as np
ROOT=Path(os.environ.get('LAB_ROOT','/work'));REPORT=ROOT/'reports';REPORT.mkdir(parents=True,exist_ok=True)
if not (ROOT/'config.json').exists():
 import shutil
 shutil.copyfile('/opt/config.json',ROOT/'config.json')
 (ROOT/'data').mkdir(exist_ok=True);shutil.copyfile('/opt/data/events.jsonl',ROOT/'data/events.jsonl')
CONFIG=json.loads((ROOT/'config.json').read_text())
def save(name,value):
 p=REPORT/name;t=p.with_suffix(p.suffix+'.tmp');t.write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str));os.replace(t,p)
def connect():
 c=sqlite3.connect(REPORT/'stream.db',timeout=30);c.execute('PRAGMA journal_mode=WAL');return c
def init():
 with connect() as c:
  c.execute('CREATE TABLE IF NOT EXISTS predictions(event_id TEXT PRIMARY KEY,phase TEXT,region TEXT,event_time TEXT,sent_ts REAL,completed_ts REAL,score REAL,features TEXT,model_version TEXT)')
  c.execute('CREATE TABLE IF NOT EXISTS windows(region TEXT,start TEXT,end TEXT,n INTEGER,PRIMARY KEY(region,start,end))')
  c.execute('CREATE TABLE IF NOT EXISTS batches(batch_id INTEGER PRIMARY KEY,n INTEGER,seconds REAL,model_ms REAL)')
def events():return [json.loads(x) for x in (ROOT/'data/events.jsonl').read_text().splitlines()]
def psi(reference,current):
 edges=np.unique(np.quantile(reference,np.linspace(0,1,11)));edges[0]=-np.inf;edges[-1]=np.inf
 if len(edges)<3:return 0.
 a=np.histogram(reference,edges)[0]+.5;b=np.histogram(current,edges)[0]+.5;a=a/a.sum();b=b/b.sum();return float(np.sum((b-a)*np.log(b/a)))
