#!/usr/bin/env python3
"""Passes requests on to a Flink REST API and logs the method and path of each.

usage: tools/record-requests.py <host:port> <log file> <lose file>

Prints the port it listens on. While <lose file> exists, a request other than GET and a
question about its state still reach Flink, but the answers are thrown away, as when a
connection breaks.
"""

import http.client
import os
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

target, log, lose = sys.argv[1:]
STATE = re.compile("/checkpoints/[0-9a-f]{32}$")


class Recorder(BaseHTTPRequestHandler):
    def forward(self):
        with open(log, "a") as file:
            file.write(f"{self.command} {self.path}\n")
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        flink = http.client.HTTPConnection(target, timeout=30)
        headers = {"Content-Type": "application/json"} if body else {}
        flink.request(self.command, self.path, body or None, headers)
        answer = flink.getresponse()
        content = answer.read()
        self.close_connection = True
        is_about_action = self.command != "GET" or STATE.search(self.path)
        if is_about_action and os.path.exists(lose):
            return
        self.send_response(answer.status)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(content)

    do_GET = do_POST = do_PATCH = do_PUT = do_DELETE = forward

    def log_message(self, *_):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Recorder)
print(server.server_port, flush=True)
server.serve_forever()
