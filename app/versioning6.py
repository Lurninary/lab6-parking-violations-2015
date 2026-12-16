from pathlib import Path
import hashlib,json,time
import pandas as pd
from deltalake import write_deltalake,DeltaTable
from common import *
rows=events();data=pd.DataFrame(rows[:1000])[['event_id','region','f0','target']]
location=str(ROOT/'versioned/delta');write_deltalake(location,data,mode='overwrite');v0=DeltaTable(location).version()
more=pd.DataFrame(rows[1000:1100])[['event_id','region','f0','target']];write_deltalake(location,more,mode='append');v1=DeltaTable(location).version()
n0=DeltaTable(location,version=v0).to_pyarrow_table().num_rows;n1=DeltaTable(location,version=v1).to_pyarrow_table().num_rows;assert n0==1000 and n1==1100
source=ROOT/'data/events.jsonl';digest=hashlib.sha256(source.read_bytes()).hexdigest()
# A local manifest records the data version without enabling Git or creating another full-data copy.
save('data-version.json',{'source_sha256':digest,'source_bytes':source.stat().st_size,'versioning':'local immutable SHA256 manifest; no remote DVC push','git_operations_performed':False})
save('delta.json',{'engine':'delta-rs/deltalake 0.22.3','versions':[v0,v1],'old_version_rows':n0,'new_version_rows':n1,'time_travel_test_passed':True,'scope':'separate local Delta transaction and time-travel experiment, not Spark write format'})
print('Delta time travel',v0,n0,v1,n1)
