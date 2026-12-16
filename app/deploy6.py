import subprocess,os,json,time,socket,datetime,hashlib,urllib.request,statistics,threading
from pathlib import Path
ROOT=Path('/work');OUT=ROOT/'reports';OUT.mkdir(exist_ok=True)
CONFIG=json.loads((ROOT/'config.json').read_text());cluster=os.environ.get('CLUSTER_NAME','lab6-us');ns='lab6';MODEL_URL='http://'+cluster+'-control-plane:30080'
def save(name,value):(OUT/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str))
def run(args,check=True,timeout=600):
 r=subprocess.run(args,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=timeout)
 with (OUT/'commands.log').open('a') as f:f.write('$ '+' '.join(args)+'\n'+('[ephemeral kubeconfig redacted]' if args[:3]==['kind','get','kubeconfig'] else r.stdout)+'\n')
 if check and r.returncode:raise RuntimeError(' '.join(args)+'\n'+r.stdout[-3500:])
 return r.stdout

def k(*args,check=True):return run(['kubectl',*args],check=check)
def apply(obj):
 p=OUT/'apply.json';p.write_text(json.dumps(obj));(ROOT/'kubernetes'/(obj['metadata']['name']+'-'+obj['kind'].lower()+'.json')).write_text(json.dumps(obj,indent=2));return k('apply','-f',str(p))
def get(kind,selector=None):
 a=['get',kind,'-n',ns,'-o','json']
 if selector:a+=['-l',selector]
 return json.loads(k(*a))

def wait(test,timeout=240):
 end=time.time()+timeout
 while time.time()<end:
  try:
   result=test()
   if result:return result
  except Exception:pass
  time.sleep(2)
 raise TimeoutError('Kubernetes condition not reached')
print('Creating kind cluster',cluster,flush=True)
config={'kind':'Cluster','apiVersion':'kind.x-k8s.io/v1alpha4','nodes':[{'role':'control-plane'}]}
p=OUT/'kind-config.json';p.write_text(json.dumps(config))
if cluster not in run(['kind','get','clusters']).splitlines():run(['kind','create','cluster','--name',cluster,'--image','kindest/node:v1.31.4','--config',str(p),'--wait','180s'])
run(['docker','network','connect','kind',socket.gethostname()],check=False)
kube=run(['kind','get','kubeconfig','--internal','--name',cluster]);Path('/tmp/kubeconfig').write_text(kube);Path('/tmp/kubeconfig').chmod(0o600);os.environ['KUBECONFIG']='/tmp/kubeconfig'
k('create','namespace',ns,check=False)
subprocess.Popen(['python3','/work/app/ui6.py'],stdout=(OUT/'kubernetes-ui.log').open('w'),stderr=subprocess.STDOUT)
# Load the locally built dataset-specific image into the isolated cluster, no registry push.
image=os.environ['APP_IMAGE']
for cached_image in [image,'prom/prometheus:v3.0.1','grafana/grafana:11.4.0','docker.redpanda.com/redpandadata/redpanda:v24.3.1','redis:7.4.1-alpine','docker.io/kubeflow/spark-operator:2.1.0','ghcr.io/apache/flink-kubernetes-operator:c703255','ghcr.io/kedacore/keda-admission-webhooks:2.16.0','ghcr.io/kedacore/keda-metrics-apiserver:2.16.0','ghcr.io/kedacore/keda:2.16.0']:
 cached=subprocess.run(['docker','exec',cluster+'-control-plane','crictl','inspecti',cached_image],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
 if cached.returncode==0:continue
 host=subprocess.run(['docker','image','inspect',cached_image],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
 if host.returncode!=0:run(['docker','pull','--quiet',cached_image])
 run(['docker','save','--platform','linux/amd64','-o','/tmp/lab-image.tar',cached_image]);loaded=run(['kind','load','image-archive','/tmp/lab-image.tar','--name',cluster],timeout=900,check=False);Path('/tmp/lab-image.tar').unlink()
 # Docker's OCI archive may contain an unused auxiliary manifest; validate the requested CRI image itself.
 run(['docker','exec',cluster+'-control-plane','crictl','inspecti',cached_image])
run(['helm','upgrade','--install','spark','/work/charts/spark-operator.tgz','-n','spark-operator','--create-namespace','--set','webhook.enable=false','--set','spark.jobNamespaces={lab6}','--wait','--timeout','600s'])
run(['helm','upgrade','--install','flink','/work/charts/flink-kubernetes-operator.tgz','-n','flink-operator','--create-namespace','--set','webhook.create=false','--wait','--timeout','600s'])
run(['helm','upgrade','--install','keda','/work/charts/keda.tgz','-n','keda','--create-namespace','--wait','--timeout','600s'])
for resource in json.loads((ROOT/'kubernetes/base.json').read_text()):apply(resource)
# Minimal RBAC scoped to the lab namespace.
apply({'apiVersion':'v1','kind':'ServiceAccount','metadata':{'name':'spark','namespace':ns}})
apply({'apiVersion':'rbac.authorization.k8s.io/v1','kind':'RoleBinding','metadata':{'name':'spark','namespace':ns},'subjects':[{'kind':'ServiceAccount','name':'spark','namespace':ns}],'roleRef':{'kind':'ClusterRole','name':'edit','apiGroup':'rbac.authorization.k8s.io'}})
# GPU profile is explicitly configuration-only; ordinary validation does not require NVIDIA hardware.
gpu={'apiVersion':'batch/v1','kind':'Job','metadata':{'name':'gpu-profile','namespace':ns},'spec':{'template':{'spec':{'restartPolicy':'Never','nodeSelector':{'accelerator':'nvidia-gpu'},'tolerations':[{'key':'nvidia.com/gpu','operator':'Exists','effect':'NoSchedule'}],'containers':[{'name':'spark','image':image,'command':['spark-submit','--conf','spark.plugins=com.nvidia.spark.SQLPlugin','--conf','spark.task.resource.gpu.amount=0.25','/opt/lab/batch6.py'],'resources':{'limits':{'nvidia.com/gpu':1,'cpu':'2','memory':'2Gi'}}}]}}}}
p=ROOT/'kubernetes/gpu-job.json';p.write_text(json.dumps(gpu,indent=2));k('apply','--dry-run=client','-f',str(p))
# Prometheus/Grafana configurations are mounted as ConfigMaps, never fake rendered screenshots.
for name,filename in [('prometheus','monitoring/prometheus.yml'),('alerts','monitoring/alerts.yml')]:
 apply({'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':name,'namespace':ns},'data':{Path(filename).name:(ROOT/filename).read_text()}})
for name,repo,port,volumes,mounts in [
 ('prometheus','prom/prometheus:v3.0.1',9090,[{'name':'config','configMap':{'name':'prometheus'}},{'name':'alerts','configMap':{'name':'alerts'}}],[{'name':'config','mountPath':'/etc/prometheus/prometheus.yml','subPath':'prometheus.yml'},{'name':'alerts','mountPath':'/etc/prometheus/alerts.yml','subPath':'alerts.yml'}]),
 ('grafana','grafana/grafana:11.4.0',3000,[],[])]:
 container={'name':name,'image':repo,'ports':[{'containerPort':port}],'resources':{'requests':{'cpu':'50m','memory':'96Mi'},'limits':{'memory':'256Mi'}},'volumeMounts':mounts}
 if name=='grafana':container['env']=[{'name':'GF_AUTH_ANONYMOUS_ENABLED','value':'true'},{'name':'GF_AUTH_ANONYMOUS_ORG_ROLE','value':'Viewer'}]
 apply({'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':name,'namespace':ns},'spec':{'replicas':1,'selector':{'matchLabels':{'app':name}},'template':{'metadata':{'labels':{'app':name}},'spec':{'containers':[container],'volumes':volumes}}}})
 apply({'apiVersion':'v1','kind':'Service','metadata':{'name':name,'namespace':ns},'spec':{'selector':{'app':name},'ports':[{'port':port,'targetPort':port}]}})
# Long-lived inference service, initialized using the same offline training code.
container={'name':'model','image':image,'imagePullPolicy':'Never','command':['sh','-c','python /opt/lab/train.py && python -m uvicorn serve6:app --host 0.0.0.0 --port 8080'],'env':[{'name':'LAB_ROOT','value':'/opt'}],'ports':[{'containerPort':8080}],'readinessProbe':{'httpGet':{'path':'/health','port':8080},'initialDelaySeconds':5,'periodSeconds':2},'resources':{'requests':{'cpu':'100m','memory':'256Mi'},'limits':{'cpu':'1','memory':'512Mi'}}}
apply({'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'model','namespace':ns},'spec':{'replicas':2,'selector':{'matchLabels':{'app':'model'}},'template':{'metadata':{'labels':{'app':'model'}},'spec':{'containers':[container]}}}})
apply({'apiVersion':'v1','kind':'Service','metadata':{'name':'model','namespace':ns},'spec':{'type':'NodePort','selector':{'app':'model'},'ports':[{'port':8080,'targetPort':8080,'nodePort':30080}]}})
k('rollout','restart','deployment/model','-n',ns);k('rollout','status','deployment/model','-n',ns,'--timeout=180s')
k('rollout','status','deployment/grafana','-n',ns,'--timeout=300s');k('rollout','status','deployment/prometheus','-n',ns,'--timeout=300s')
for service,local,remote in [('grafana',3000,3000),('prometheus',9090,9090),('model',8080,8080)]:
 subprocess.Popen(['kubectl','port-forward','-n',ns,'svc/'+service,f'{local}:{remote}','--address','0.0.0.0'],stdout=(OUT/(service+'-port.log')).open('w'),stderr=subprocess.STDOUT)
time.sleep(3)
# Configure the real Grafana service through its local administration API.
import base64
headers={'Authorization':'Basic '+base64.b64encode(b'admin:admin').decode(),'Content-Type':'application/json'}
def grafana_post(path,body):
 request=urllib.request.Request('http://127.0.0.1:3000'+path,data=json.dumps(body).encode(),headers=headers)
 return urllib.request.urlopen(request,timeout=10).read()
wait(lambda:urllib.request.urlopen('http://127.0.0.1:3000/api/health',timeout=3).status==200)
if not json.loads(urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:3000/api/datasources',headers=headers)).read()):grafana_post('/api/datasources',{'name':'Prometheus','uid':'prometheus','type':'prometheus','access':'proxy','url':'http://prometheus:9090','isDefault':True})
panels=[]
for i,(title,expr) in enumerate([('Node CPU','rate(node_cpu_seconds_total[1m])'),('Node memory','node_memory_MemAvailable_bytes'),('Model requests','lab_http_requests_total'),('Schema compliance','lab_schema_compliance'),('Model health','up{job="model"}'),('Drift PSI','lab_data_drift_score')]):
 panels.append({'id':i+1,'title':title,'type':'timeseries','gridPos':{'x':(i%2)*12,'y':(i//2)*8,'w':12,'h':8},'targets':[{'expr':expr,'refId':'A'}],'datasource':{'type':'prometheus','uid':'prometheus'}})
grafana_post('/api/dashboards/db',{'dashboard':{'uid':'lab6','title':'Lab6 '+CONFIG['dataset'],'schemaVersion':39,'panels':panels,'time':{'from':'now-15m','to':'now'},'refresh':'5s'},'overwrite':True})
for i in range(20):
 request=urllib.request.Request(MODEL_URL+'/predict',data=json.dumps({'values':[0,10,20,1]}).encode(),headers={'Content-Type':'application/json'});urllib.request.urlopen(request).read()
# Health probes during experiments report only the observed interval, not a long-term SLA proof.
probes=[];stop=threading.Event()
def monitor():
 while not stop.is_set():
  t=time.time()
  try:
   with urllib.request.urlopen(MODEL_URL+'/health',timeout=2) as r:ok=r.status==200
  except Exception:ok=False
  probes.append({'ts':t,'ok':ok});time.sleep(.5)
threading.Thread(target=monitor,daemon=True).start()
results=[]
for profile in ['baseline','dynamic']:
 name='archive-'+profile
 k('delete','sparkapplication',name,'-n',ns,'--ignore-not-found','--wait=true')
 conf={'spark.sql.shuffle.partitions':'8','spark.eventLog.enabled':'false','spark.executor.memoryOverhead':'128m','spark.driver.memoryOverhead':'128m','spark.kubernetes.executor.deleteOnTermination':'false','spark.kubernetes.driver.deleteOnTermination':'false','spark.dynamicAllocation.enabled':str(profile=='dynamic').lower()}
 if profile=='dynamic':conf.update({'spark.dynamicAllocation.shuffleTracking.enabled':'true','spark.dynamicAllocation.minExecutors':'0','spark.dynamicAllocation.initialExecutors':'1','spark.dynamicAllocation.maxExecutors':'2','spark.dynamicAllocation.executorIdleTimeout':'5s','spark.dynamicAllocation.schedulerBacklogTimeout':'1s'})
 app={'apiVersion':'sparkoperator.k8s.io/v1beta2','kind':'SparkApplication','metadata':{'name':name,'namespace':ns},'spec':{'type':'Python','pythonVersion':'3','mode':'cluster','image':image,'imagePullPolicy':'Never','mainApplicationFile':'local:///opt/lab/batch6.py','sparkVersion':'3.5.3','restartPolicy':{'type':'Never'},'sparkConf':conf,'driver':{'cores':1,'memory':'512m','serviceAccount':'spark'},'executor':{'cores':1,'instances':2 if profile=='baseline' else 1,'memory':'512m'}}}
 (ROOT/f'kubernetes/spark-{profile}.json').write_text(json.dumps(app,indent=2));apply(app);print('Running',profile,flush=True)
 samples=[];end=time.time()+480;failed=None
 while time.time()<end:
  state=json.loads(k('get','sparkapplication',name,'-n',ns,'-o','json')).get('status',{}).get('applicationState',{}).get('state')
  pods=get('pods','sparkoperator.k8s.io/app-name='+name)['items']
  active=[p for p in pods if p.get('status',{}).get('phase')=='Running' and p['metadata']['labels'].get('spark-role')=='executor']
  samples.append({'ts':time.time(),'executors':len(active),'state':state})
  if state=='COMPLETED':break
  if state in ['FAILED','SUBMISSION_FAILED']:failed=state;break
  time.sleep(1)
 logs=k('logs',name+'-driver','-n',ns,check=False);(OUT/(profile+'-driver.log')).write_text(logs)
 if failed or 'LAB_RESULT=' not in logs:raise RuntimeError(profile+' Spark failed: '+str(failed)+'\n'+logs[-3000:])
 result=json.loads(next(l.split('LAB_RESULT=',1)[1] for l in logs.splitlines() if 'LAB_RESULT=' in l));result['profile']=profile
 core_seconds=sum((b['ts']-a['ts'])*a['executors'] for a,b in zip(samples,samples[1:]));result['executor_core_seconds']=core_seconds
 result['driver_seconds']=samples[-1]['ts']-samples[0]['ts'];result['cost_model_usd']=(core_seconds*.04+result['driver_seconds']*.04)/3600
 result['cost_source']='explicit scenario: 0.04 USD per vCPU-hour, not a provider invoice; driver included; local CPU reserved-core-seconds measured from pod samples'
 save(profile+'-samples.json',samples);results.append(result)
 k('delete','sparkapplication',name,'-n',ns,'--wait=true');k('delete','pod','-l','sparkoperator.k8s.io/app-name='+name,'-n',ns,'--ignore-not-found')
# Pod deletion is a real fault; the Deployment controller restores the model pod.
pod=get('pods','app=model')['items'][0]['metadata']['name'];start=time.time();k('delete','pod',pod,'-n',ns,'--wait=false');k('rollout','status','deployment/model','-n',ns,'--timeout=180s');recovery=time.time()-start
# Local safe deployment: a failed candidate cannot replace the healthy model; then rollout undo.
k('patch','deployment','model','-n',ns,'-p',json.dumps({'spec':{'strategy':{'type':'RollingUpdate','rollingUpdate':{'maxUnavailable':0,'maxSurge':1}},'template':{'spec':{'containers':[{'name':'model','command':['sh','-c','exit 42']}]}}}}))
time.sleep(12)
failed_candidate=get('pods','app=model')['items'];save('failed-candidate-pods.json',failed_candidate)
k('rollout','undo','deployment/model','-n',ns);k('rollout','status','deployment/model','-n',ns,'--timeout=180s')
old_ready=any(any(v.get('ready') for v in pod.get('status',{}).get('containerStatuses',[])) for pod in failed_candidate);assert old_ready
save('safe-deploy.json',{'bad_candidate_command':'exit 42','old_ready_replica_preserved':old_ready,'rollback_command_executed':True,'scope':'local Kubernetes RollingUpdate, not a remote GitHub Actions run'})
# Exercise KEDA against a real deployment; the cron scaler provides a deterministic local scaling test.
scaled={'apiVersion':'keda.sh/v1alpha1','kind':'ScaledObject','metadata':{'name':'model-scaling','namespace':ns},'spec':{'scaleTargetRef':{'name':'model'},'pollingInterval':5,'minReplicaCount':1,'maxReplicaCount':2,'triggers':[{'type':'cron','metadata':{'timezone':'Etc/UTC','start':'0 0 * * *','end':'59 23 * * *','desiredReplicas':'2'}}]}}
k('scale','deployment/model','--replicas=1','-n',ns);apply(scaled);wait(lambda:json.loads(k('get','deployment/model','-n',ns,'-o','json')).get('status',{}).get('readyReplicas',0)>=2,120);save('keda-scaling.json',{'replicas_before':1,'ready_replicas_after':json.loads(k('get','deployment/model','-n',ns,'-o','json'))['status']['readyReplicas'],'trigger':'cron, deterministic local scaling test, not Kafka lag'});save('keda-hpa.json',json.loads(k('get','hpa','-n',ns,'-o','json')))
# Local data versioning and actual Delta time travel, without a remote Git or data push.
run(['docker','run','--name',cluster+'-versioning','-e','LAB_ROOT=/opt',image,'python','/opt/lab/versioning6.py'])
run(['docker','cp',cluster+'-versioning:/opt/reports/.',str(OUT)])
run(['docker','rm',cluster+'-versioning'])

dvc_image=os.environ.get('DVC_IMAGE')
if dvc_image:
 run(['docker','run','--name',cluster+'-dvc',dvc_image]);run(['docker','cp',cluster+'-dvc:/work/reports/.',str(OUT)]);run(['docker','rm',cluster+'-dvc'])
stop.set();save('health-probes.json',probes)
base,opt=results;savings=(1-opt['cost_model_usd']/base['cost_model_usd'])*100
checksums=[[(p['records'],p['checksum']) for p in x['phases']] for x in results];assert checksums[0]==checksums[1]
summary={'dataset':CONFIG['dataset'],'variant':CONFIG['variant'],'profiles':results,'cost_savings_percent':savings,'cost_model_only':True,'same_work_verified':True,'observed_probe_availability':sum(p['ok'] for p in probes)/len(probes),'availability_scope_seconds':probes[-1]['ts']-probes[0]['ts'],'long_term_sla_proven':False,'pod_recovery_seconds':recovery,'gpu_executed':False,'gpu_client_validation':True,'operators':['Spark','Flink','KEDA'],'actual_kubernetes_execution':True,'external_git_push_performed':False}
# Cost efficiency requires an independent ideal-time reference: no invented number is substituted.
cpu=opt.get('executor_cpu_seconds');summary['cost_efficiency_percent']=100*cpu/(2*opt['seconds']) if cpu is not None else None;summary['cost_efficiency_lower_bound_measured']=cpu is not None;summary['cost_efficiency_requirement_verified']=False;summary['ideal_time_is_lower_bound']=True;summary['cost_efficiency_definition']='ideal CPU lower bound at two cores divided by measured job wall time; includes idle schedule and overhead, not a cloud bill'
summary['variant_cost_gate_passed']=savings>=30 if CONFIG['variant']==3 else bool(summary['cost_efficiency_percent'] is not None and summary['cost_efficiency_percent']>85)
save('results.json',summary);save('cluster-pods.json',json.loads(k('get','pods','-A','-o','json')))
print('## METRICS ##',flush=True)
metrics={'REQUIRED_COST_SAVINGS':30 if CONFIG['variant']==3 else 'not applicable: cost efficiency >85%','ACHIEVED_COST_SAVINGS':savings,'SYSTEM_AVAILABILITY':summary['observed_probe_availability'],'COST_PER_JOB':opt['cost_model_usd'],'DATA_DRIFT_SCORE':float(run(['docker','run','--rm','-e','LAB_ROOT=/opt',image,'python','-c',"from common import *;r=events();c=int(.75*len(r));print(psi(np.array([x['f0'] for x in r[:c]]),np.array([x['f0'] for x in r[c:]])))"]).strip().splitlines()[-1])}
metrics.update({'REQUIRED_COST_EFFICIENCY_PERCENT':85 if CONFIG['variant']==4 else None,'COST_EFFICIENCY_LOWER_BOUND_PERCENT':summary['cost_efficiency_percent'],'UNIQUE_COST_GATE_PASSED':summary['variant_cost_gate_passed'],'LONG_TERM_SLA_PROVEN':False})
save('metrics.json',metrics)
image_info=json.loads(run(['docker','image','inspect',image]))[0]
save('image-info.json',{'image':image,'image_id':image_info['Id'],'image_bytes':image_info['Size'],'memory_for_docker_gib':6,'fixture_rows':CONFIG['fixture_rows'],'registry_push_performed':False})
save('checks.json',{'functional_checks_passed':True,'scope':'bootstrap assertions, completed Spark jobs, DVC/Delta, rollout and GPU dry-run; business gates separately recorded'})
for key,value in metrics.items():print(str(key)+'='+str(value),flush=True)
(OUT/'complete').write_text('done')
while True:time.sleep(30)
