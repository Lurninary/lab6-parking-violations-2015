import os,time,json,threading
from fastapi import FastAPI,HTTPException
from pydantic import BaseModel
from prometheus_client import Counter,Gauge,generate_latest,CONTENT_TYPE_LATEST
from starlette.responses import Response
from common import *
import onnxruntime as ort
app=FastAPI(title='Archive model serving');requests_total=Counter('lab_http_requests_total','Requests');drift=Gauge('lab_data_drift_score','PSI');quality=Gauge('lab_schema_compliance','Schema compliance');source=events();quality.set(float(np.mean([bool(r.get('event_id')) and bool(r.get('region')) and all(np.isfinite(float(r.get('f'+str(i),float('nan')))) for i in range(4)) for r in source])));
cut=int(.75*len(source));drift.set(psi(np.array([r['f0'] for r in source[:cut]]),np.array([r['f0'] for r in source[cut:]])))
class Input(BaseModel):values:list[float]
session=None
@app.get('/health')
def health():return {'status':'ok','dataset':CONFIG['dataset'],'mode':'archive_fixture'}
@app.get('/metrics')
def metrics():return Response(generate_latest(),media_type=CONTENT_TYPE_LATEST)
@app.post('/predict')
def predict(row:Input):
 global session
 requests_total.inc()
 if len(row.values)!=4:raise HTTPException(422,'exactly four features required')
 if session is None:session=ort.InferenceSession(str(ROOT/'models/model.onnx'))
 import numpy as np
 return {'probability':float(session.run(None,{'input':np.array([row.values],dtype='float32')})[1][0,1]),'model_version':json.loads((REPORT/'model.json').read_text())['version']}
