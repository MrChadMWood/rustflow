#!/usr/bin/env python3
"""Read-only first-field-gate probes against trusted RustFlow Python sources.
No native process, credentials, network or SDK loader is exercised. The gate
probe intentionally stops immediately, and cannot certify worker dispatch.
"""
from __future__ import annotations
import argparse,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
class GateAccepted(Exception): pass
class GateRejected(Exception): pass

def run(root: Path) -> dict:
    def exact(value, expected):
        missing=set(expected)-value.keys();extra=value.keys()-set(expected)
        if missing or extra: raise GateRejected(json.dumps({'missing':sorted(missing),'extra':sorted(extra)}))
        raise GateAccepted('Stopped before any SDK load or execution')
    base=dict.fromkeys(('source_record','source_utf8','implementation_identity','implementation_descriptor','callable','input_bindings','configuration','permission','authoring','declared_outputs','runtime_context','secret_bindings'))
    provider=dict(base,driver_authorization={},driver_artifact_digest='synthetic')
    results=[]
    for filename,frame,expected in [('task.py',base,'ACCEPTED'),('task.py',provider,'REJECTED'),('provider_task.py',provider,'ACCEPTED'),('provider_task.py',base,'REJECTED')]:
        p=root/'python/rustflow_worker'/filename
        ns={'exact':exact}
        exec(compile(p.read_bytes(),str(p),'exec'),ns)
        try:ns['execute_task'](None,None,frame,None)
        except GateAccepted as e:status,detail='ACCEPTED',str(e)
        except GateRejected as e:status,detail='REJECTED',str(e)
        except Exception as e:status,detail='INCONCLUSIVE',type(e).__name__+': '+str(e)
        else:status,detail='INCONCLUSIVE','First gate not observed'
        results.append({'worker':filename,'frame':'provider' if frame is provider else 'ordinary','observed':status,'expected':expected,'matched':status==expected,'detail':detail})
    return {'scope':'Python first field gates only; NOT native qualification','results':results}
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('root',type=Path)
    result=run(p.parse_args().root.resolve(strict=True));print(json.dumps(result,indent=2));return 0 if all(r['matched'] for r in result['results']) else 1
if __name__=='__main__':raise SystemExit(main())
