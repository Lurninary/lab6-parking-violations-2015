import json,time,os
from pyspark.sql import SparkSession,functions as F
spark=SparkSession.builder.appName('archive-regional-job').getOrCreate();spark.sparkContext.setLogLevel('WARN')
source=spark.read.json('/opt/data/events.jsonl').select('event_id','region','f0','f1','f2','f3','target')
start=time.time();summaries=[]
for i in range(3):
 t=time.time();rows=source.repartition(8).groupBy('region').agg(F.count('*').alias('n'),F.sum('target').alias('positives'),F.avg('f0').alias('mean_f0')).orderBy('region').collect()
 summaries.append({'phase':i,'seconds':time.time()-t,'records':sum(r.n for r in rows),'checksum':sum(r.positives for r in rows)})
 if i<2:time.sleep(16)
import urllib.request
try:
 stages=json.loads(urllib.request.urlopen('http://127.0.0.1:4040/api/v1/applications/'+spark.sparkContext.applicationId+'/stages').read());cpu_seconds=sum(float(x.get('executorCpuTime',0))/1e9 for x in stages if x.get('status')=='COMPLETE')
except Exception:cpu_seconds=None
print('LAB_RESULT='+json.dumps({'dataset':json.loads(open('/opt/config.json').read())['dataset'],'seconds':time.time()-start,'phases':summaries,'dynamic_allocation':spark.conf.get('spark.dynamicAllocation.enabled'),'executor_cpu_seconds':cpu_seconds,'executor_idle_timeout':spark.conf.get('spark.dynamicAllocation.executorIdleTimeout','not-set')},sort_keys=True),flush=True)
spark.stop()
