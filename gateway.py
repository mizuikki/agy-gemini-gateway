#!/usr/bin/env python3
"""agy Gemini streaming gateway.

agy uses ``:streamGenerateContent?alt=sse`` for streaming in Gemini mode.
This gateway rewrites those requests into non-streaming ``:generateContent``
calls, waits for the full GenerateContentResponse, and re-emits it as SSE
events that agy can parse.

All configuration comes from a JSON config file (``--config``); environment
variables are not read:

* ``upstream.base_url``: upstream address (replaces ``GOOGLE_GEMINI_BASE_URL``)
* ``upstream.api_key``: upstream key (replaces ``GEMINI_API_KEY``)

Config values (especially api_key / auth_token) are never printed or logged.

Standard library only.
"""

from __future__ import annotations

import argparse
import base64
import gzip
import hmac
import json
import os
import sys
import time
import zlib
from datetime import datetime
from http.client import HTTPConnection, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import BaseRequestHandler
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

STREAM_MARK = ":streamGenerateContent"
DEFAULT_UPSTREAM = "https://generativelanguage.googleapis.com"

HOP_BY_HOP = {
    "host",
    "content-length",
    "accept-encoding",
    "transfer-encoding",
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "upgrade",
    "expect",
}


class Config:
    """Runtime configuration loaded from the JSON config file."""

    def __init__(
        self,
        host: str,
        port: int,
        upstream_base_url: str,
        api_key: str,
        timeout: float,
        auth_token: str,
        timezone: ZoneInfo,
        compress_requests: bool,
        compress_min_bytes: int,
    ):
        self.host = host
        self.port = port
        self.upstream_base_url = upstream_base_url
        self.api_key = api_key
        self.timeout = timeout
        self.auth_token = auth_token
        self.timezone = timezone
        self.compress_requests = compress_requests
        self.compress_min_bytes = compress_min_bytes


def load_config(path: str, args) -> Config:
    data = {}
    if path:
        if not os.path.exists(path):
            raise SystemExit(f"config file not found: {path}")
        try:
            with open(path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"invalid config JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise SystemExit("config root must be a JSON object")

    server = data.get("server") or {}
    upstream = data.get("upstream") or {}
    if not isinstance(server, dict) or not isinstance(upstream, dict):
        raise SystemExit("config 'server'/'upstream' must be JSON objects")

    # Accept top-level aliases for easier migration from environment variables.
    base_url = (
        args.upstream_base_url
        or upstream.get("base_url")
        or data.get("upstream_base_url")
        or data.get("GOOGLE_GEMINI_BASE_URL")
        or DEFAULT_UPSTREAM
    )
    api_key = (
        upstream.get("api_key")
        or data.get("api_key")
        or data.get("GEMINI_API_KEY")
        or ""
    )
    timeout = args.timeout or upstream.get("timeout_seconds") or 300.0
    auth_token = server.get("auth_token") or data.get("auth_token") or ""
    timezone_name = str(
        server.get("timezone") or data.get("timezone") or "UTC"
    ).strip() or "UTC"
    try:
        timezone = ZoneInfo(timezone_name)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise SystemExit(f"invalid server.timezone: {timezone_name}") from exc

    compress_requests = upstream.get(
        "compress_requests", data.get("compress_requests", False)
    )
    if not isinstance(compress_requests, bool):
        raise SystemExit("upstream.compress_requests must be true or false")
    try:
        compress_min_bytes = int(
            upstream.get("compress_min_bytes", data.get("compress_min_bytes", 1048576))
        )
    except (TypeError, ValueError) as exc:
        raise SystemExit("upstream.compress_min_bytes must be an integer") from exc
    if compress_min_bytes < 0:
        raise SystemExit("upstream.compress_min_bytes must be >= 0")

    config = Config(
        host=args.host or server.get("host") or "0.0.0.0",
        port=args.port or server.get("port") or 8787,
        upstream_base_url=str(base_url).strip(),
        api_key=str(api_key).strip(),
        timeout=float(timeout),
        auth_token=str(auth_token).strip(),
        timezone=timezone,
        compress_requests=compress_requests,
        compress_min_bytes=compress_min_bytes,
    )
    if not config.upstream_base_url:
        raise SystemExit("upstream.base_url must not be empty")
    return config


class GatewayServer(ThreadingHTTPServer):
    """Threaded HTTP server that carries the gateway configuration."""

    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_class: type[BaseRequestHandler],
        config: Config,
    ) -> None:
        super().__init__(server_address, handler_class)
        self.config = config

    def handle_error(self, request, client_address) -> None:
        # Client cancellations are normal; do not print a traceback for them.
        exc = sys.exc_info()[1]
        if isinstance(
            exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)
        ):
            return
        super().handle_error(request, client_address)


def join_upstream(base: str, path: str, query: str) -> str:
    """Join the incoming path/query with the upstream base without duplicating version prefixes."""
    if "://" not in base:
        base = "https://" + base
    b = urlsplit(base)
    base_path = b.path.rstrip("/")
    req_path = path if path.startswith("/") else "/" + path
    if base_path:
        if req_path == base_path:
            req_path = "/"
        elif req_path.startswith(base_path + "/"):
            req_path = req_path[len(base_path):]
    full_path = base_path + req_path
    return urlunsplit((b.scheme, b.netloc, full_path or "/", query, ""))


def strip_query(query: str, names) -> str:
    items = [(k, v) for k, v in parse_qsl(query, keep_blank_values=True) if k not in names]
    return urlencode(items)


def strip_alt(query: str) -> str:
    return strip_query(query, {"alt"})


def format_timestamp(moment: datetime) -> str:
    """Render an aware datetime as RFC 3339, using ``Z`` for UTC."""
    text = moment.isoformat(timespec="seconds")
    if text.endswith("+00:00"):
        return text[:-6] + "Z"
    return text


# ---------------------------------------------------------------------------
# thoughtSignature normalization
#
# Some Gemini-compatible gateways append ".<base64(json)>" metadata after the
# standard base64 signature. agy decodes this field as Go []byte with strict
# base64, so the '.' triggers "illegal base64 data".
#
# Fix (bidirectional and reversible):
#   upstream -> agy: if the signature is not valid base64, base64-encode the
#                    whole string before sending it to agy;
#   agy -> upstream: if the received string decodes to printable text that
#                    contains '.', restore the original upstream signature.
# This keeps agy parsing happy while round-tripping the exact signature back
# to the upstream on every tool-call turn.
# ---------------------------------------------------------------------------


def _b64_valid(value: str) -> bool:
    try:
        base64.b64decode(value, validate=True)
        return True
    except Exception:
        return False


def _is_printable(raw: bytes) -> bool:
    return all(b in (9, 10, 13) or 32 <= b < 127 for b in raw)


def _signature_for_client(value: str) -> str:
    if not value or _b64_valid(value):
        return value
    return base64.b64encode(value.encode("utf-8")).decode("ascii")


def _signature_for_upstream(value: str) -> str:
    if not value:
        return value
    if "." in value and not _b64_valid(value):
        return value
    try:
        raw = base64.b64decode(value, validate=True)
    except Exception:
        return value
    if not raw or not _is_printable(raw):
        return value
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return value
    if "." not in text:
        return value
    return text


def _map_signatures(obj, transform) -> bool:
    """Recursively transform thoughtSignature values; returns whether anything changed."""
    changed = False
    stack = [obj]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            for key, value in current.items():
                if key == "thoughtSignature" and isinstance(value, str):
                    new_value = transform(value)
                    if new_value != value:
                        current[key] = new_value
                        changed = True
                elif isinstance(value, (dict, list)):
                    stack.append(value)
        elif isinstance(current, list):
            for item in current:
                if isinstance(item, (dict, list)):
                    stack.append(item)
    return changed



class BadRequest(Exception):
    pass


class GatewayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "agy-gemini-gateway/1.0"
    client_disconnected = False

    def version_string(self) -> str:
        return self.server_version

    @property
    def config(self) -> Config:
        server = self.server
        assert isinstance(server, GatewayServer), "GatewayHandler requires GatewayServer"
        return server.config

    # Suppress the default access log (it contains the full path/query).
    def log_message(self, format: str, *args) -> None:  # noqa: N802, A002
        return

    def do_GET(self):  # noqa: N802
        self._maybe_health()

    def do_HEAD(self):  # noqa: N802
        self._maybe_health()

    def do_POST(self):  # noqa: N802
        self._proxy()

    def do_PUT(self):  # noqa: N802
        self._proxy()

    def do_PATCH(self):  # noqa: N802
        self._proxy()

    def do_DELETE(self):  # noqa: N802
        self._proxy()

    def _maybe_health(self):
        if self.path.split("?", 1)[0] == "/healthz":
            self._send(
                200,
                "application/json; charset=utf-8",
                b'{"status":"ok"}',
            )
            return
        self._proxy()

    def _authorized(self, query: str) -> bool:
        """Optional inbound auth: when auth_token is set, check x-goog-api-key / Bearer / ?key=."""
        expected = self.config.auth_token
        if not expected:
            return True
        expected_bytes = expected.encode("utf-8")
        candidates = []
        header_key = self.headers.get("x-goog-api-key")
        if header_key:
            candidates.append(header_key.strip())
        auth = self.headers.get("Authorization") or ""
        if auth.lower().startswith("bearer "):
            candidates.append(auth[7:].strip())
        for key, value in parse_qsl(query, keep_blank_values=True):
            if key == "key":
                candidates.append(value)
                break
        return any(
            hmac.compare_digest(c.encode("utf-8"), expected_bytes) for c in candidates
        )

    # ------------------------------------------------------------------ body

    def _read_chunked(self) -> bytes:
        out = bytearray()
        while True:
            line = self.rfile.readline(65536)
            if not line:
                break
            size_field = line.split(b";", 1)[0].strip()
            try:
                size = int(size_field, 16)
            except ValueError as exc:
                raise BadRequest("invalid chunked encoding") from exc
            if size == 0:
                while True:
                    trailer = self.rfile.readline(65536)
                    if trailer in (b"\r\n", b"\n", b""):
                        break
                break
            out += self.rfile.read(size)
            self.rfile.read(2)  # trailing CRLF
        return bytes(out)

    def _read_body(self) -> bytes:
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in te:
            data = self._read_chunked()
        else:
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                length = 0
            data = self.rfile.read(length) if length > 0 else b""

        ce = (self.headers.get("Content-Encoding") or "").lower().strip()
        if not data or ce in ("", "identity"):
            return data
        if ce in ("gzip", "x-gzip"):
            return gzip.decompress(data)
        if ce == "deflate":
            try:
                return zlib.decompress(data)
            except zlib.error:
                return zlib.decompress(data, -zlib.MAX_WBITS)
        raise BadRequest("unsupported content-encoding: " + ce)

    @staticmethod
    def _rewrite_request_body(body: bytes, is_stream: bool) -> bytes:
        if not body:
            return body
        try:
            obj = json.loads(body)
        except json.JSONDecodeError as exc:
            if is_stream:
                raise BadRequest("stream request body is not valid JSON") from exc
            return body
        changed = _map_signatures(obj, _signature_for_upstream)
        if is_stream and isinstance(obj, dict):
            if obj.pop("stream", None) is not None:
                changed = True
            if obj.pop("stream_options", None) is not None:
                changed = True
        if not changed:
            return body
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()

    @staticmethod
    def _normalize_response(body: bytes, content_type: str) -> bytes:
        if not body or "json" not in (content_type or "").lower():
            return body
        try:
            obj = json.loads(body)
        except json.JSONDecodeError:
            return body
        if not _map_signatures(obj, _signature_for_client):
            return body
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()

    # ------------------------------------------------------------- upstream

    def _upstream_headers(self, content_encoding: str | None = None) -> dict:
        cfg = self.config
        headers = {}
        for key, value in self.headers.items():
            low = key.lower()
            if low in HOP_BY_HOP:
                continue
            # The body has already been decoded, so never copy the client's
            # Content-Encoding. It is set explicitly below if we re-compress.
            if low == "content-encoding":
                continue
            # When an upstream key is configured, do not forward client auth headers.
            if cfg.api_key and low in ("x-goog-api-key", "authorization"):
                continue
            headers[key] = value
        if content_encoding:
            headers["Content-Encoding"] = content_encoding
        if cfg.api_key:
            headers["x-goog-api-key"] = cfg.api_key
        headers["Accept-Encoding"] = "identity"
        return headers

    def _call_upstream(
        self,
        method: str,
        url: str,
        body: bytes,
        timeout: float,
        content_encoding: str | None = None,
    ):
        u = urlsplit(url)
        if u.scheme not in ("http", "https") or not u.hostname:
            raise BadRequest("invalid upstream URL")
        conn_cls = HTTPSConnection if u.scheme == "https" else HTTPConnection
        conn = conn_cls(u.hostname, u.port, timeout=timeout)
        target = urlunsplit(("", "", u.path or "/", u.query, ""))
        try:
            send_body = body if (body or method in ("POST", "PUT", "PATCH")) else None
            conn.request(
                method,
                target,
                body=send_body,
                headers=self._upstream_headers(content_encoding),
            )
            resp = conn.getresponse()
            raw = resp.read()
            status = resp.status
            ctype = resp.getheader("Content-Type") or "application/json"
            encoding = (resp.getheader("Content-Encoding") or "").lower().strip()
        finally:
            conn.close()

        if encoding in ("gzip", "x-gzip") and raw:
            raw = gzip.decompress(raw)
        elif encoding == "deflate" and raw:
            try:
                raw = zlib.decompress(raw)
            except zlib.error:
                raw = zlib.decompress(raw, -zlib.MAX_WBITS)
        return status, ctype, raw

    # --------------------------------------------------------------- reply

    def _send(self, status: int, ctype: str, payload: bytes, extra=None) -> bool:
        try:
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(payload)))
            if extra:
                for k, v in extra.items():
                    self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD" and payload:
                self.wfile.write(payload)
                self.wfile.flush()
            return True
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            # The client (agy) went away; stop writing and let the caller log it.
            self.client_disconnected = True
            self.close_connection = True
            return False

    def _send_error_json(self, status: int, message: str):
        body = json.dumps(
            {"error": {"code": status, "message": message}},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
        self._send(status, "application/json; charset=utf-8", body)

    @staticmethod
    def _to_sse(raw: bytes) -> bytes:
        text = raw.decode("utf-8", "replace")
        if text.lstrip().startswith("data:"):
            # Upstream already returned SSE; normalize signatures and pass it through.
            return GatewayHandler._normalize_sse(raw)
        try:
            obj = json.loads(text)
        except json.JSONDecodeError as exc:
            raise BadRequest("upstream response is not JSON") from exc
        if isinstance(obj, dict) and "error" in obj and "candidates" not in obj:
            raise BadRequest("upstream returned an error payload")
        chunks = obj if isinstance(obj, list) else [obj]
        out = []
        for chunk in chunks:
            _map_signatures(chunk, _signature_for_client)
            out.append(
                b"data: "
                + json.dumps(chunk, ensure_ascii=False, separators=(",", ":")).encode()
                + b"\n\n"
            )
        return b"".join(out)

    @staticmethod
    def _normalize_sse(raw: bytes) -> bytes:
        text = raw.decode("utf-8", "replace")
        events = text.split("\n\n")
        normalized = []
        for event in events:
            lines = []
            for line in event.split("\n"):
                stripped = line.strip()
                if stripped.startswith("data:"):
                    payload = stripped[5:].strip()
                    if payload and payload != "[DONE]":
                        try:
                            obj = json.loads(payload)
                        except json.JSONDecodeError:
                            lines.append(line)
                            continue
                        if _map_signatures(obj, _signature_for_client):
                            line = "data: " + json.dumps(
                                obj, ensure_ascii=False, separators=(",", ":")
                            )
                lines.append(line)
            normalized.append("\n".join(lines))
        result = "\n\n".join(normalized)
        if not result.endswith("\n\n"):
            result += "\n\n"
        return result.encode()

    # ---------------------------------------------------------------- main

    def _proxy(self):
        started = time.time()
        self.client_disconnected = False
        path, _, query = self.path.partition("?")
        log_path = path
        is_stream = self.command.upper() == "POST" and STREAM_MARK in path
        status = 502
        mode = "passthrough"
        try:
            cfg = self.config
            body = self._read_body()
            if not self._authorized(query):
                status = 401
                self._send_error_json(401, "unauthorized")
                return

            # With an upstream key configured, do not forward the client key (header or ?key=).
            if cfg.api_key:
                query = strip_query(query, {"key"})

            body = self._rewrite_request_body(body, is_stream)
            if is_stream:
                query = strip_alt(query)
                path = path.replace(STREAM_MARK, ":generateContent")
                mode = "converted-stream"

            content_encoding = None
            if (
                cfg.compress_requests
                and body
                and len(body) >= cfg.compress_min_bytes
            ):
                original_size = len(body)
                body = gzip.compress(body, compresslevel=6)
                content_encoding = "gzip"
                mode = f"{mode},gzip:{original_size}->{len(body)}"

            url = join_upstream(cfg.upstream_base_url, path, query)
            status, ctype, raw = self._call_upstream(
                self.command, url, body, cfg.timeout, content_encoding
            )

            if is_stream and 200 <= status < 300:
                try:
                    payload = self._to_sse(raw)
                except BadRequest:
                    # If conversion fails, relay the upstream body as-is for debugging.
                    mode = "stream-passthrough"
                    self._send(status, ctype, self._normalize_response(raw, ctype))
                    return
                self._send(
                    status,
                    "text/event-stream; charset=utf-8",
                    payload,
                    {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
                )
                return

            self._send(status, ctype, self._normalize_response(raw, ctype))
        except BadRequest as exc:
            status = 400
            self._send_error_json(400, str(exc))
        except Exception as exc:  # noqa: BLE001
            status = 502
            self._send_error_json(502, "gateway error: " + type(exc).__name__)
            print(f"gateway error: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        finally:
            elapsed = time.time() - started
            if self.client_disconnected:
                status = 499
                mode = f"{mode},client-disconnected"
            # Log only method/path/status; never log the query string, headers, or body.
            print(
                f"{format_timestamp(datetime.now(self.config.timezone))} "
                f"{self.command} {log_path} "
                f"-> {status} [{mode}] {elapsed:.2f}s",
                file=sys.stderr,
                flush=True,
            )


def main() -> int:
    parser = argparse.ArgumentParser(description="agy Gemini streaming-to-non-streaming conversion gateway")
    parser.add_argument(
        "--config",
        default=None,
        help="Path to the JSON config file (defaults to ./config.json when present)",
    )
    parser.add_argument("--host", default=None, help="Override the listen address")
    parser.add_argument("--port", type=int, default=None, help="Override the listen port")
    parser.add_argument(
        "--upstream-base-url",
        dest="upstream_base_url",
        default=None,
        help="Override upstream.base_url",
    )
    parser.add_argument("--timeout", type=float, default=None, help="Override the upstream request timeout in seconds")
    args = parser.parse_args()

    config_path = args.config
    if config_path is None and os.path.exists("config.json"):
        config_path = "config.json"
    config = load_config(config_path or "", args)

    if config.auth_token and not config.api_key:
        print(
            "warning: auth_token is enabled but upstream.api_key is empty; "
            "the client-provided key will be forwarded upstream.",
            file=sys.stderr,
            flush=True,
        )

    probe = config.upstream_base_url
    u = urlsplit(probe if "://" in probe else "https://" + probe)
    default_port = 443 if u.scheme == "https" else 80
    if u.hostname in ("127.0.0.1", "localhost", "::1") and (
        u.port or default_port
    ) == config.port:
        print(
            "warning: upstream.base_url points at this gateway itself; this causes a request loop.",
            file=sys.stderr,
            flush=True,
        )

    server = GatewayServer((config.host, config.port), GatewayHandler, config)

    print(
        f"agy-gemini-gateway listening on http://{config.host}:{config.port} "
        f"(config: {config_path or 'defaults'}; upstream: configured; "
        f"upstream key: {'set in config' if config.api_key else 'client-provided'}; "
        f"auth: {'on' if config.auth_token else 'off'}; "
        f"timezone: {config.timezone.key}; "
        f"compress: {'on >= ' + str(config.compress_min_bytes) + 'B' if config.compress_requests else 'off'})",
        file=sys.stderr,
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
