"""Test fixtures: ``FileServer``, a local HTTP server for download tests."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


class FileServer:
    """Local HTTP server for download tests. Records every request's path and headers.

    Routes:
      /files/<any>/<name>    200, body = ``files[name]`` (or b"data:<name>")
      /secure/<name>         like /files, but 401 unless the key arrives as Bearer, X-API-Key or ?api_key
      /cd?name=<raw>         200 with Content-Disposition filename="<raw>"
      /cdstar                200 with an RFC 5987 filename* (UTF-8)
      /redirect              302 to http://localhost:<port>/landing/file.bin (a different host name)
      /nolength              200 without Content-Length
      /short                 Content-Length 1000, sends 10 bytes, closes
      /slow                  sends 64 KB every 50 ms for ~30 s (for cancel tests)
      /flaky/<n>/<name>      503 for the first <n> requests to that path, then 200
      /busy                  429 with Retry-After: 1 the first time, then 200
      /always500             500 every time
      /resume/<name>         RESUME_BODY with ETag "v1". First request: sends half, then closes.
                             Range + If-Range "v1" requests get a 206 with the rest
      /noresume/<name>       like /resume, but ignores Range and always sends the whole body (200)
      /resumestar/<name>     like /resume, but the 206 has Content-Range "bytes N-M/*" (total
                             unknown) and no Content-Length
      anything else          404
    """

    RESUME_BODY = bytes(range(256)) * 1200  # 300 KB, easy to check byte for byte

    KEY = "s3cret-key"

    def __init__(self, files: dict[str, bytes] | None = None):
        import re
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from urllib.parse import parse_qs, unquote, urlsplit

        self.files = files or {}
        self.requests: list[dict] = []
        self.counts: dict[str, int] = {}
        self.etag, self.body = '"v1"', self.RESUME_BODY  # what the /resume paths send; change to test
        self.if_range = True  # False: a server that sends a range whatever If-Range says
        self.refuse_ranges = False  # True: 416 for any range
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _body(self, data: bytes, headers=None, length=True):
                self.send_response(200)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                if length:
                    self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                url = urlsplit(self.path)
                q = parse_qs(url.query)
                outer.requests.append({"path": url.path, "query": q, "headers": dict(self.headers)})
                parts = unquote(url.path).strip("/").split("/")
                name = parts[-1]
                n = outer.counts[url.path] = outer.counts.get(url.path, 0) + 1
                try:
                    if parts[0] == "flaky":
                        if n <= int(parts[1]):
                            self.send_error(503, "Busy")
                            return None
                        return self._body(f"data:{name}".encode())
                    if parts[0] == "busy":
                        if n == 1:
                            self.send_response(429)
                            self.send_header("Retry-After", "1")
                            self.send_header("Content-Length", "0")
                            self.end_headers()
                            return None
                        return self._body(b"not busy now")
                    if parts[0] == "always500":
                        self.send_error(500, "Broken")
                        return None
                    if parts[0] in ("resume", "noresume", "resumestar"):
                        body = outer.body
                        rng = re.match(r"bytes=(\d+)-$", self.headers.get("Range", ""))
                        resumes = parts[0] in ("resume", "resumestar")
                        if rng and outer.refuse_ranges:
                            self.send_error(416)
                            return None
                        same = self.headers.get("If-Range") == outer.etag or not outer.if_range
                        if resumes and rng and same:
                            start = int(rng.group(1))
                            star = parts[0] == "resumestar"
                            self.send_response(206)
                            self.send_header("ETag", outer.etag)
                            total = "*" if star else str(len(body))
                            self.send_header("Content-Range", f"bytes {start}-{len(body) - 1}/{total}")
                            if star:
                                self.close_connection = True
                            else:
                                self.send_header("Content-Length", str(len(body) - start))
                            self.end_headers()
                            self.wfile.write(body[start:])
                            return None
                        self.send_response(200)
                        self.send_header("ETag", outer.etag)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        if n == 1:  # first request: cut off half way
                            self.wfile.write(body[: len(body) // 2])
                            self.close_connection = True
                            return None
                        self.wfile.write(body)
                        return None
                    if parts[0] == "files":
                        return self._body(outer.files.get(name, f"data:{name}".encode()))
                    if parts[0] == "secure":
                        ok = (
                            self.headers.get("Authorization") == f"Bearer {outer.KEY}"
                            or self.headers.get("X-API-Key") == outer.KEY
                            or q.get("api_key") == [outer.KEY]
                        )
                        if not ok:
                            self.send_error(401, "Unauthorized")
                            return None
                        return self._body(outer.files.get(name, f"data:{name}".encode()))
                    if parts[0] == "cd":
                        raw = q.get("name", ["x.bin"])[0]
                        return self._body(b"cd", {"Content-Disposition": f'attachment; filename="{raw}"'})
                    if parts[0] == "cdstar":
                        cd = "attachment; filename=\"fallback.zip\"; filename*=UTF-8''Vol%C3%A9%2001.zip"
                        return self._body(b"cdstar", {"Content-Disposition": cd})
                    if parts[0] == "redirect":
                        self.send_response(302)
                        self.send_header("Location", f"http://localhost:{outer.port}/landing/file.bin")
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return None
                    if parts[0] == "landing":
                        return self._body(b"landed")
                    if parts[0] == "nolength":
                        self.close_connection = True
                        return self._body(b"no length here", length=False)
                    if parts[0] == "short":
                        self.send_response(200)
                        self.send_header("Content-Length", "1000")
                        self.end_headers()
                        self.wfile.write(b"0123456789")
                        self.close_connection = True
                        return None
                    if parts[0] == "slow":
                        import time

                        self.send_response(200)
                        self.send_header("Content-Length", str(64 * 1024 * 600))
                        self.end_headers()
                        for _ in range(600):
                            self.wfile.write(b"x" * 64 * 1024)
                            self.wfile.flush()
                            time.sleep(0.05)
                        return None
                    self.send_error(404)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return None

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.httpd.daemon_threads = True
        self.port = self.httpd.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()
