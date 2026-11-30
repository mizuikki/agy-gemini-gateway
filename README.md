# agy-gemini-gateway

A local/containerized conversion gateway. When agy runs in Gemini mode it sends
streaming `:streamGenerateContent?alt=sse` requests; if the upstream (for example
`https://upstream.example`) has a broken streaming implementation, this gateway
calls the non-streaming `:generateContent` endpoint instead, waits for the full
`GenerateContentResponse`, and re-emits it as SSE events that agy can parse.

The gateway itself **does not read any environment variables**; all configuration
comes from a JSON file. Standard library only.

## Configuration

Copy the example and edit it:

```bash
cp config.example.json config.json
```

```json
{
  "server": {
    "host": "0.0.0.0",
    "port": 8787,
    "auth_token": "",
    "timezone": "America/Los_Angeles"
  },
  "upstream": {
    "base_url": "https://upstream.example",
    "api_key": "",
    "timeout_seconds": 300,
    "compress_requests": false,
    "compress_min_bytes": 1048576
  }
}
```

| Key | Description |
|---|---|
| `server.host` | Listen address; use `0.0.0.0` in containers, `127.0.0.1` for local-only use |
| `server.port` | Listen port, default `8787` |
| `server.auth_token` | Optional. When non-empty, validates inbound `x-goog-api-key` / `Authorization: Bearer` / `?key=`; only used in "gateway holds the key" mode |
| `server.timezone` | IANA timezone used for log timestamps, default `UTC`. Logs are RFC 3339 with an explicit offset; UTC renders as `Z` |
| `upstream.base_url` | Upstream address; replaces `GOOGLE_GEMINI_BASE_URL` |
| `upstream.api_key` | Optional. When empty, the client-provided key is forwarded upstream; when set, it is always used for upstream calls |
| `upstream.timeout_seconds` | Upstream non-streaming request timeout, default `300` |
| `upstream.compress_requests` | Optional. Gzip request bodies before sending them upstream; disabled by default |
| `upstream.compress_min_bytes` | Minimum decoded body size to compress, default `1048576` (1 MiB) |

### Two authentication modes

**A. Client-provided key (pure conversion, recommended)**

- `upstream.api_key` is empty and `server.auth_token` is empty;
- agy sets `GEMINI_API_KEY` to the real upstream key;
- the gateway forwards the client's `x-goog-api-key` / `Authorization` / `?key=`
  unchanged and holds no secret;
- every client uses its own quota and the gateway config contains no credentials;
- do not enable `auth_token` in this mode. agy's key would be validated as a
  gateway token and then forwarded upstream, which only works if it equals the
  upstream key.

**B. Gateway holds the key**

- set `upstream.api_key` to the upstream key;
- the gateway discards the client key and always uses the configured key;
- optionally set `auth_token` to protect inbound access: agy sets
  `GEMINI_API_KEY` to that token, and the gateway swaps it for `upstream.api_key`
  when calling the upstream.

For easier migration, the top-level keys `GOOGLE_GEMINI_BASE_URL` and
`GEMINI_API_KEY` are also accepted:

```json
{
  "GOOGLE_GEMINI_BASE_URL": "https://upstream.example",
  "GEMINI_API_KEY": "YOUR_UPSTREAM_KEY"
}
```

In mode B, `config.json` contains a secret and is listed in `.gitignore` and
`.dockerignore`. Logs never include `upstream.base_url`, `api_key`, `auth_token`,
query strings, or headers.

## Docker deployment

```bash
cp config.example.json config.json
# Edit config.json: set upstream.base_url / upstream.api_key as needed
docker compose up -d --build
docker compose logs -f
```

- By default the port is published on `127.0.0.1:8787`. To use it from other LAN
  devices, bind a specific private address in `docker-compose.yml`
  (for example `"192.0.2.10:8787:8787"`).
  - Mode A (client-provided key): the gateway holds no secret, but still prefer
    binding to a private address and never expose it to the public internet.
  - Mode B (gateway holds the key): **always set `server.auth_token`**, otherwise
    anyone on the same network can consume your upstream quota.
- The mounted `config.json` must be readable by the container user (uid 10001),
  otherwise the container fails with
  `PermissionError: /config/config.json`. After deploying, run:
  `chown 10001:10001 config.json && chmod 600 config.json`.
- The container runs as a non-root user (uid 10001) with the config mounted
  read-only.
- `zoneinfo` uses the system tzdata present in the base image, so any IANA
  value in `server.timezone` resolves; the container clock itself remains UTC.
- Health check: `GET /healthz` returns `{"status":"ok"}`.

Equivalent manual build/run:

```bash
docker build -t agy-gemini-gateway .
docker run -d --restart unless-stopped \
  -p 127.0.0.1:8787:8787 \
  -v "$PWD/config.json:/config/config.json:ro" \
  agy-gemini-gateway
```

## Running locally (without Docker)

```bash
python3 gateway.py --config config.json
```

Optional overrides: `--host`, `--port`, `--upstream-base-url`, `--timeout`.
Without `--config`, the gateway tries to read `config.json` from the current
directory.

## Pointing agy at the gateway

The gateway does not read environment variables, but **agy itself** still uses
`GOOGLE_GEMINI_BASE_URL` to select the API base. That is client behavior:

```bash
# Mode A (client-provided key): use the real upstream key
GOOGLE_GEMINI_BASE_URL=http://<gateway-ip>:8787 GEMINI_API_KEY=<upstream-key> agy

# Mode B (gateway holds the key) without auth_token: any non-empty value works
GOOGLE_GEMINI_BASE_URL=http://<gateway-ip>:8787 GEMINI_API_KEY=placeholder agy

# Mode B with auth_token: GEMINI_API_KEY must equal auth_token
GOOGLE_GEMINI_BASE_URL=http://<gateway-ip>:8787 GEMINI_API_KEY=<auth_token> agy
```

In mode B the gateway discards the client key and uses `upstream.api_key`
instead. If the upstream key is exactly the value you want clients to use, set
`auth_token` to the same value.

## Behavior

- Only `POST ...:streamGenerateContent` is intercepted:
  - `:streamGenerateContent` in the URL becomes `:generateContent`
  - the `alt=sse` query parameter is removed
  - `stream` / `stream_options` fields are removed from the request body
- All other requests (`GET /v1beta/models`, `:countTokens`, `:generateContent`,
  etc.) are passed through unchanged.
- Supports chunked request bodies, gzip/deflate request compression, and gzip
  responses.
- Request bodies are decoded before inspection, and the client's
  `Content-Encoding` is never forwarded upstream.
- With `upstream.compress_requests` enabled, decoded bodies of at least
  `compress_min_bytes` are gzipped and sent with `Content-Encoding: gzip`.
- Non-2xx upstream responses are relayed unchanged; JSON arrays from the
  upstream are split into individual SSE events.
- If the upstream already returns SSE, signatures are normalized and the stream
  is passed through.
- The server only listens on the configured address; `GET /healthz` does not
  call the upstream and requires no authentication.
- If the client disconnects while the upstream call is in flight, the gateway
  stops writing, closes the connection, and logs the request as
  `499 [client-disconnected]` without a traceback.

## Log timestamps

Every request line starts with an RFC 3339 timestamp carrying an explicit
offset, for example `2026-11-30T03:46:45Z` (UTC) or
`2026-11-30T11:46:45+08:00` (`Asia/Shanghai`). `server.timezone` selects the
zone, and the default `UTC` renders as `Z`. Docker's own log prefix stays in
UTC, so use the gateway line when comparing local times.

## thoughtSignature compatibility

Some Gemini-compatible gateways append `.<base64(json)>` metadata after the
standard base64 signature, for example:

```
...k=.eyJlbmRwb2ludF9zbHVnIjoiZXhhbXBsZS9tb2RlbCJ9
```

agy decodes `thoughtSignature` as Go `[]byte` with strict base64, so the `.`
produces:

```
illegal base64 data at input byte ...
```

The gateway normalizes signatures in both directions, reversibly:

- **upstream → agy**: if the signature is not valid base64, the whole string is
  base64-encoded before being sent to agy, so agy can parse it;
- **agy → upstream**: if the received string base64-decodes to printable text
  containing `.`, the original upstream signature is restored.

As a result, signatures echoed back during multi-turn tool calls reach the
upstream unchanged.

## Notes

- Non-streaming means the **time to first token equals the full upstream
  generation time**. If agy uses a short timeout, raise both
  `upstream.timeout_seconds` and the client timeout.
- Only `POST :streamGenerateContent` is converted.
- The upstream must support `:generateContent`; `finishReason`, `usageMetadata`,
  tool calls, and other fields are preserved as-is.
- The default `300` second upstream timeout matches typical edge limits
  (Cloudflare returns 524 after about five minutes); raise it only if your
  upstream legitimately needs longer non-streaming generations.
- `upstream.compress_requests` is off by default because not every
  Gemini-compatible gateway accepts gzip request bodies; verify the upstream
  before enabling it.
- Never expose an unauthenticated gateway port to the public internet.

## License

[MIT](LICENSE) © 2026 mizuikki
