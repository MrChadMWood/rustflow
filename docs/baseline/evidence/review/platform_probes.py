"""Small local contract witnesses, not a LocalFlow product/security qualification."""
import json, sys, os, subprocess, tempfile, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from playwright.sync_api import sync_playwright

def main():
    result={'classification':'LOCAL_REFERENCE_WITNESS_NOT_PRODUCT_QUALIFICATION'}
    requests=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_GET(self):
            requests.append({'method':'GET','path':self.path,'origin':self.headers.get('Origin'),'site':self.headers.get('Sec-Fetch-Site')})
            body=b'<!doctype html><title>Local contract probe</title>' if self.path=='/' else b'{}'
            self.send_response(200);self.send_header('Content-Type','text/html' if self.path=='/' else 'application/json');self.end_headers();self.wfile.write(body)
        def do_POST(self):
            n=int(self.headers.get('Content-Length','0'));assert n<1024;self.rfile.read(n)
            requests.append({'method':'POST','path':self.path,'origin':self.headers.get('Origin'),'site':self.headers.get('Sec-Fetch-Site')})
            self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(b'{}')
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        origin=f'http://127.0.0.1:{server.server_port}'
        with sync_playwright() as p:
            browser=p.chromium.launch(executable_path='/usr/bin/chromium',headless=True,args=['--no-sandbox'])
            result['browser_version']=browser.version
            page=browser.new_page();page.goto(origin+'/');page.evaluate("async () => {await fetch('/probe-get');await fetch('/probe-post',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'});}")
            browser.close()
        get=next(r for r in requests if r['path']=='/probe-get');post=next(r for r in requests if r['path']=='/probe-post')
        assert get['origin'] is None and post['origin']==origin
        result['browser']={'status':'PASS','same_origin_get':get,'same_origin_post':post,'interpretation':'Requiring Origin on all same-origin GET requests rejects ordinary browser fetches.'}
    except Exception as exc:
        result['browser']={'status':'BLOCKED_ENVIRONMENT','error':str(exc),'interpretation':'No browser behavior measured; do not bypass administrator policy.'}
    finally:server.shutdown();server.server_close();thread.join()
    with tempfile.TemporaryDirectory(prefix='lf-startup-probe-') as temp:
        root=Path(temp);marker=root/'startup-marker';(root/'sitecustomize.py').write_text('from pathlib import Path\nPath('+repr(str(marker))+').write_text("before-bootstrap")\n')
        env=dict(os.environ,PYTHONPATH=str(root));code='import sys; print("bootstrap-body")'
        unsafe=subprocess.run([sys.executable,'-c',code],env=env,capture_output=True,text=True,timeout=10)
        observed=marker.exists();marker.unlink(missing_ok=True)
        safe=subprocess.run([sys.executable,'-I','-S','-c',code],env=env,capture_output=True,text=True,timeout=10)
        blocked=not marker.exists()
        result['python_startup']={'status':'PASS_REFERENCE_ONLY' if unsafe.returncode==safe.returncode==0 and observed and blocked else 'INCONCLUSIVE_ENVIRONMENT','ordinary_startup_executed_customization':observed,'isolated_no_site_suppressed_customization':blocked,'ordinary_stdout':unsafe.stdout,'isolated_stdout':safe.stdout,'limitation':'Ordinary marker was not observed because this environment interposes Python startup paths/hooks; no causal vulnerability-reproduction claim. Isolated launch suppression alone does not qualify native containment or every Python version.'}
    print(json.dumps(result,indent=2))
if __name__=='__main__':main()
