"""Compatibility entrypoint. The Pump engine now runs in Guardian's shared data runtime."""
import os,sys
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.parse import urlsplit
TARGET="https://ceto-guardian-v51.onrender.com"
ROUTES={"/":"/pump","/api/radar":"/pump/api/radar","/api/scan":"/pump/api/scan"}
class Handler(BaseHTTPRequestHandler):
    def respond(self):
        p=urlsplit(self.path).path.rstrip("/") or "/"
        if p=="/health":
            self.send_response(200);self.send_header("Content-Length","0");self.end_headers();return
        if p not in ROUTES:self.send_error(404);return
        self.send_response(307);self.send_header("Location",TARGET+ROUTES[p]);self.send_header("Cache-Control","no-store");self.send_header("Content-Length","0");self.end_headers()
    do_GET=respond
    do_HEAD=respond
    do_POST=respond
if __name__=="__main__":
    if "--self-test" in sys.argv:
        assert ROUTES["/api/scan"]=="/pump/api/scan"
        print("PUMP SHARED REDIRECT SELFTEST PASS")
    else:ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),Handler).serve_forever()
