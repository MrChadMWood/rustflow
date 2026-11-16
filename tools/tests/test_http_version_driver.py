"""Shipped operation against a real local authenticated service; not scheduler qualification."""
import http.server
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import threading
import unittest

ROOT=Path(__file__).resolve().parents[2]
SOURCE=ROOT/'python/rustflow_worker/http_version.py'


class HttpVersionDriver(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.observations=[]

    @classmethod
    def tearDownClass(cls):
        destination=os.environ.get('RUSTFLOW_HTTP_DRIVER_EVIDENCE')
        if destination:
            path=Path(destination)
            if not path.resolve().is_relative_to(ROOT/'target'):raise AssertionError('Evidence path')
            with path.open('x') as stream:
                json.dump(dict(scope='AUTHENTICATED_HTTP_COMPONENT_ONLY',observations=cls.observations),stream,indent=2)
                stream.write('\n')

    def setUp(self):
        self.credential='driver-'+secrets.token_hex(24)
        self.requests=[];self.status=200;self.chunk_size=None;self.extra_headers=[];self.drip_delay=0
        self.stopped=threading.Event();self.handlers=[]
        self.body=b'{"version_id":"v7","byte_count":"8","rows":"2","check_status":"PASS"}'
        outer=self
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                outer.handlers.append(threading.current_thread())
                outer.requests.append((self.path,self.headers.get('Authorization')=='Bearer '+outer.credential))
                self.send_response(outer.status)
                if outer.chunk_size:self.send_header('Transfer-Encoding','chunked')
                else:self.send_header('Content-Length',str(len(outer.body)))
                if outer.status==302:self.send_header('Location',outer.endpoint+'/redirect-target')
                for name,value in outer.extra_headers:self.send_header(name,value)
                self.end_headers()
                try:
                    if outer.chunk_size:
                        for offset in range(0,len(outer.body),outer.chunk_size):
                            chunk=outer.body[offset:offset+outer.chunk_size]
                            self.wfile.write(('%x\r\n'%len(chunk)).encode()+chunk+b'\r\n')
                            self.wfile.flush()
                        self.wfile.write(b'0\r\n\r\n')
                    elif outer.drip_delay:
                        for byte in outer.body:
                            if outer.stopped.wait(outer.drip_delay):break
                            self.wfile.write(bytes([byte]));self.wfile.flush()
                    else:self.wfile.write(outer.body)
                except (BrokenPipeError,ConnectionResetError):pass
            def log_message(self,*args):pass
        self.server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Handler)
        self.server.daemon_threads=True
        self.endpoint='http://127.0.0.1:'+str(self.server.server_port)+'/version'
        self.thread=threading.Thread(target=self.server.serve_forever)
        self.thread.start()
        def cleanup():
            self.stopped.set()
            self.server.shutdown();self.server.server_close();self.thread.join(timeout=3)
            self.assertFalse(self.thread.is_alive(),'HTTP witness did not exit')
            for handler in self.handlers:
                handler.join(timeout=3);self.assertFalse(handler.is_alive(),'HTTP handler did not exit')
        self.addCleanup(cleanup)

    def invoke(self,**changes):
        request=dict(driver_id='rustflow.http-version.v1',operation='read_version',account_scope='account-a',resource_scope='objects.orders',subject_id='orders',endpoint=self.endpoint)
        request.update(changes)
        script="""import json,sys
payload=json.loads(sys.stdin.read());namespace={}
exec(compile(payload.pop('source'),'driver-payload','exec'),namespace)
try: print(json.dumps({'report':namespace['read_version'](payload['request'],payload['credential'])}))
except Exception as error: print(json.dumps({'error':str(error)}))
"""
        # Credentials travel only over this fixture's private stdin pipe.
        result=subprocess.run([sys.executable,'-I','-S','-c',script],input=json.dumps(dict(source=SOURCE.read_text(),request=request,credential=self.credential)),
            capture_output=True,text=True,timeout=5,env=dict(os.environ,HTTP_PROXY='http://127.0.0.1:1'))
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertNotIn(self.credential,result.stdout+result.stderr)
        output=json.loads(result.stdout)
        self.observations.append(dict(case=self.id(),report_received='report' in output,error=output.get('error'),
            observed_requests=len(self.requests),all_requests_authenticated=all(authorized for _,authorized in self.requests)))
        return output

    def test_authenticated_read_returns_only_declared_version_check_and_metrics(self):
        result=self.invoke()
        self.assertEqual(result,dict(report=dict(data=dict(subject_id='orders',version_id='v7',byte_count='8'),
            check=dict(subject_id='orders',version_id='v7',status='PASS'),metrics=dict(subject_id='orders',values=dict(rows='2')))))
        self.assertEqual(self.requests,[('/version',True)])

    def test_errors_redirects_oversized_and_secret_bearing_unknown_fields_emit_no_report(self):
        for status,body in [(401,self.credential.encode()),(302,b'ignored'),(200,b'x'*8193),
            (200,json.dumps(dict(version_id='v7',byte_count='8',rows='2',check_status='PASS',credential=self.credential)).encode()),
            (200,b'{"version_id":"v7","version_id":"v8","byte_count":"8","rows":"2","check_status":"PASS"}')]:
            with self.subTest(status=status,bytes=len(body)):
                self.status,self.body=status,body
                self.assertEqual(self.invoke(),dict(error='HTTP_VERSION_FAILED'))
        self.assertEqual(len(self.requests),5,'redirects must not issue a second request')

    def test_header_injection_and_endpoint_substitution_refuse_before_network_io(self):
        valid=self.credential
        self.credential+='\r\nX-Leak: invalid'
        self.assertEqual(self.invoke(),dict(error='HTTP_VERSION_FAILED'))
        self.credential=valid
        for endpoint in ('http://example.com/version',self.endpoint+'?credential=untrusted',
                self.endpoint.replace('/version','/../version'),self.endpoint.replace('/version','/%2e%2e/version'),
                'https://example.com:/version','https://user:password@example.com/version'):
            with self.subTest(endpoint=endpoint):
                self.assertEqual(self.invoke(endpoint=endpoint),dict(error='HTTP_VERSION_FAILED'))
        self.assertEqual(self.requests,[])

    def test_reflected_literal_credential_in_an_otherwise_valid_version_is_not_reported(self):
        body=json.dumps(dict(version_id=self.credential,byte_count='8',rows='2',check_status='PASS'))
        escaped=body.replace(self.credential,''.join('\\u%04x'%ord(char) for char in self.credential))
        for encoded,chunk_size in ((body,None),(escaped,None),(body,1),(escaped,1)):
            with self.subTest(json_escaped=encoded!=body,chunk_size=chunk_size):
                self.body=encoded.encode();self.chunk_size=chunk_size
                # A model-valid token is not automatically safe metadata.
                self.assertEqual(self.invoke(),dict(error='HTTP_VERSION_FAILED'))

    def test_aggregate_http_framing_budget_bounds_headers_and_tiny_chunk_work(self):
        self.extra_headers=[('X-Oversized','x'*40000)]
        self.assertEqual(self.invoke(),dict(error='HTTP_VERSION_FAILED'))
        self.extra_headers=[];self.body=b' '*5900+self.body
        self.assertIn('report',self.invoke(),'same decoded body must fit without chunk-framing overhead')
        self.chunk_size=1
        self.assertEqual(self.invoke(),dict(error='HTTP_VERSION_FAILED'))
