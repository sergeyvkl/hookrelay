"""Убивает hookrelay под нагрузкой и проверяет, что каждое принятое событие дошло.

python3 scripts/crash_test.py target/release/hookrelay
"""

import http.client
import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import time

PORT = 18099
delivered: list[str] = []
accepted: set[str] = set()


class Target(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["content-length"] or 0))
        delivered.append(self.headers["x-hookrelay-id"])
        time.sleep(0.01)
        self.send_response(200)
        self.send_header("content-length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


def start(binary, folder):
    env = {**os.environ, "HOOKRELAY_ADMIN_TOKEN": "crash-test-0123456789"}
    process = subprocess.Popen([binary, "c.toml"], cwd=folder, env=env, stdout=subprocess.DEVNULL)
    for _ in range(100):
        try:
            http.client.HTTPConnection("127.0.0.1", PORT, timeout=1).request("GET", "/health")
            return process
        except OSError:
            time.sleep(0.05)
    sys.exit("hookrelay не запустился")


def send(sender):
    connection = http.client.HTTPConnection("127.0.0.1", PORT, timeout=5)
    try:
        for n in range(100000):
            connection.request("POST", "/in/a", b"{}", {"x-event-id": f"{sender}-{n}"})
            response = connection.getresponse()
            body = response.read()
            if response.status == 202:
                accepted.add(str(json.loads(body)["id"]))
    except (OSError, http.client.HTTPException):
        pass  # сервер убит


target = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Target)
threading.Thread(target=target.serve_forever, daemon=True).start()
binary = os.path.abspath(sys.argv[1])
with tempfile.TemporaryDirectory() as folder:
    with open(os.path.join(folder, "c.toml"), "w") as f:
        f.write(f'listen = "127.0.0.1:{PORT}"\n[sources.a]\ntarget = "http://127.0.0.1:{target.server_port}/"\nid_header = "x-event-id"\n')
    for _ in range(3):
        process = start(binary, folder)
        senders = [threading.Thread(target=send, args=(f"{time.time()}-{i}",)) for i in range(8)]
        for s in senders:
            s.start()
        time.sleep(0.4)
        process.kill()
        process.wait()
        for s in senders:
            s.join()
    process = start(binary, folder)
    deadline = time.time() + 60
    while accepted - set(delivered) and time.time() < deadline:
        time.sleep(0.1)
    process.terminate()
    process.wait()

lost = accepted - set(delivered)
print(f"принято {len(accepted)}, потеряно {len(lost)}, доставлено повторно {len(delivered) - len(set(delivered))}")
sys.exit(bool(lost) or not accepted)
