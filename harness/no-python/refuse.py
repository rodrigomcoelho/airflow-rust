"""Stands in for the original api-server: answers 501 to everything, so nothing reaches Python."""

import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Refuse(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(501)
        self.send_header("Content-Length", "0")
        self.end_headers()

    do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = do_OPTIONS = do_GET


# The front door appends its own arguments after the port.
ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Refuse).serve_forever()
