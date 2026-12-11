#!/usr/bin/env python3
"""Máy chủ tĩnh không cache: sửa file xong chỉ cần tải lại trang.
Dùng: python3 serve.py [cổng]   (mặc định 8765), hoặc `make visual` từ thư mục gốc."""
import http.server
import socketserver
import sys


class NoCache(http.server.SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header("Cache-Control", "no-store, max-age=0")
        super().end_headers()


port = int(sys.argv[1]) if len(sys.argv) > 1 else 8765
socketserver.TCPServer.allow_reuse_address = True
with socketserver.TCPServer(("", port), NoCache) as srv:
    print(f"http://localhost:{port}/")
    srv.serve_forever()
