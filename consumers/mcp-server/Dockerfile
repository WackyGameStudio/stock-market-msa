FROM python:3.12-slim

WORKDIR /app
RUN pip install --no-cache-dir httpx>=0.28.0 && useradd -r -u 10001 mcpuser
COPY server.py /app/server.py
USER mcpuser

ENTRYPOINT ["python", "/app/server.py"]
