import json,pickle,time
import numpy as np
from sklearn.pipeline import make_pipeline
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score,accuracy_score
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType
import onnxruntime as ort
from common import *
rows=events();cut=int(.75*len(rows));cols=['f0','f1','f2','f3']
x=np.array([[r[k] for k in cols] for r in rows],dtype='float32');y=np.array([r['target'] for r in rows]);train=x[:cut];test=x[cut:]
model=make_pipeline(SimpleImputer(strategy='median'),StandardScaler(),LogisticRegression(max_iter=1000,class_weight='balanced',random_state=42));model.fit(train,y[:cut]);p=model.predict_proba(test)[:,1]
onnx=convert_sklearn(model,initial_types=[('input',FloatTensorType([None,4]))],options={id(model[-1]):{'zipmap':False}},target_opset=17)
folder=ROOT/'models';folder.mkdir(exist_ok=True);(folder/'model.onnx').write_bytes(onnx.SerializeToString())
session=ort.InferenceSession(str(folder/'model.onnx'));op=session.run(None,{'input':test})[1][:,1];error=float(np.max(np.abs(op-p)));assert error<1e-4
version=hashlib.sha256((folder/'model.onnx').read_bytes()).hexdigest()
auc=float(roc_auc_score(y[cut:],p)) if len(np.unique(y[cut:]))==2 else None
save('model.json',{'dataset':CONFIG['dataset'],'target':CONFIG['target'],'train_rows':cut,'test_rows':len(test),'split':'chronological convenience fixture; source IDs disjoint','test_auc':auc,'test_accuracy':float(accuracy_score(y[cut:],p>=.5)),'onnx_max_abs_difference':error,'version':version,'features':cols,'future_fields_excluded':True})
print('trained',version,auc)
