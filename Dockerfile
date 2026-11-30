FROM python:3.12-slim

WORKDIR /app

COPY gateway.py /app/gateway.py

RUN useradd --system --uid 10001 --no-create-home gateway
USER gateway

EXPOSE 8787

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD ["python3", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8787/healthz', timeout=2)"]

ENTRYPOINT ["python3", "-I", "/app/gateway.py"]
CMD ["--config", "/config/config.json"]
