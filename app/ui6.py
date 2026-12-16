from http.server import BaseHTTPRequestHandler,HTTPServer
from pathlib import Path
import subprocess,json,html,os
ROOT=Path(os.environ.get('LAB_UI_ROOT','/work'));REPORT=ROOT/'reports'
class Handler(BaseHTTPRequestHandler):
 def do_GET(self):
  mode='live Kubernetes API'
  if os.environ.get('LAB_UI_ARCHIVE')=='1':
   data=json.loads((REPORT/'cluster-pods.json').read_text());mode='archived observed Kubernetes snapshot; not live'
  else:
   data=json.loads(subprocess.check_output(['kubectl','get','pods','-A','-o','json'],text=True))
  rows=[]
  for p in data['items']:
   s=p.get('status',{});ready=sum(x.get('ready',False) for x in s.get('containerStatuses',[]));images=', '.join(x['image'] for x in p['spec']['containers'])
   cells=[p['metadata'].get('namespace',''),p['metadata']['name'],s.get('phase',''),str(ready),images]
   rows.append('<tr>'+''.join('<td>'+html.escape(x)+'</td>' for x in cells)+'</tr>')
  dataset=json.loads((ROOT/'config.json').read_text())['dataset']
  body='<html><meta charset="utf-8"><style>body{font:14px Arial;margin:24px}table{border-collapse:collapse;width:100%}td,th{border:1px solid #ccc;padding:8px;text-align:left}th{background:#e8eef8}h1{color:#204370}</style><h1>Kubernetes: '+html.escape(dataset)+'</h1><p>Read-only laboratory UI. '+mode+'</p><table><tr><th>Namespace</th><th>Pod</th><th>Phase</th><th>Ready containers</th><th>Images</th></tr>'+''.join(rows)+'</table></html>'
  self.send_response(200);self.send_header('Content-Type','text/html; charset=utf-8');self.end_headers();self.wfile.write(body.encode())
HTTPServer(('0.0.0.0',int(os.environ.get('LAB_UI_PORT','8081'))),Handler).serve_forever()
