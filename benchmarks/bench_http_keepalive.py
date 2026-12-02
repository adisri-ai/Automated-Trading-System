"""
Measures what connection reuse is worth.  Uses a LOCAL TLS server, so only the handshake CPU cost shows up; over a real
WAN each new connection additionally costs >= 2 network round trips (TCP + TLS1.3), which is far larger.
    python benchmarks/bench_http_keepalive.py
"""
import http.server
import os
import ssl
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import types

import requests
from requests.adapters import HTTPAdapter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from broker.smartapi_utils.fast_http import install_keepalive

d = tempfile.mkdtemp()
subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{d}/k.pem", "-out", f"{d}/c.pem",
                "-days", "1", "-subj", "/CN=localhost"], check=True, capture_output=True)


class H(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        # Without this the server's two small writes (headers, then body) hit Nagle's algorithm + the client's
        # delayed ACK and every response stalls ~40 ms - an artefact that would swamp the measurement.
        self.request.setsockopt(__import__("socket").IPPROTO_TCP, __import__("socket").TCP_NODELAY, 1)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0)); self.rfile.read(n)
        body = b'{"status":true,"data":{"orderid":"1"}}'
        self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

    def log_message(self, *a): pass


srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); ctx.load_cert_chain(f"{d}/c.pem", f"{d}/k.pem")
srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
threading.Thread(target=srv.serve_forever, daemon=True).start()
url = f"https://127.0.0.1:{srv.server_address[1]}/order"

fake_module = types.SimpleNamespace(requests=requests)        # stands in for SmartApi.smartConnect
session = install_keepalive(module=fake_module)


def run(fn, n=300):
    xs = []
    for _ in range(n):
        t = time.perf_counter_ns(); fn(); xs.append((time.perf_counter_ns() - t) / 1e3)
    return xs


no_reuse = run(lambda: requests.request("POST", url, json={"a": 1}, verify=False, timeout=5))      # what the SDK does today
reuse = run(lambda: fake_module.requests.request("POST", url, json={"a": 1}, verify=False, timeout=5))
q = lambda xs, p: sorted(xs)[int(p * len(xs))]
print(f"new TCP+TLS connection per call (SDK today): p50={statistics.median(no_reuse):8.0f} us  p99={q(no_reuse,.99):8.0f} us")
print(f"pooled keep-alive session (fast_http)      : p50={statistics.median(reuse):8.0f} us  p99={q(reuse,.99):8.0f} us")
print(f"loopback saving per order call: ~{statistics.median(no_reuse)-statistics.median(reuse):.0f} us "
      f"(+ >=2 WAN round trips: with a 20 ms RTT that is >= 40 ms per call)")
