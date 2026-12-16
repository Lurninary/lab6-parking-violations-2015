from pathlib import Path
import subprocess,json,hashlib,shutil
root=Path('/work');out=root/'reports';out.mkdir(exist_ok=True)
def call(args):return subprocess.check_output(args,cwd=root,text=True,stderr=subprocess.STDOUT)
init=call(['dvc','init','--no-scm']);added=call(['dvc','add','data/events.jsonl']);status=call(['dvc','status']);version=call(['dvc','version'])
config=(root/'.dvc/config').read_text();pointer=(root/'data/events.jsonl.dvc').read_text()
(out/'dvc-pointer.yml').write_text(pointer);(out/'dvc-status.txt').write_text(status);(out/'dvc-version.txt').write_text(version)
(out/'dvc.json').write_text(json.dumps({'actual_dvc':True,'mode':'--no-scm','source_sha256':hashlib.sha256((root/'data/events.jsonl').read_bytes()).hexdigest(),'status':status,'git_add_commit_push_performed':False,'remote_push_performed':False,'scope':'local fixture tracking, cache stays in disposable container'},indent=2))
print(status)
