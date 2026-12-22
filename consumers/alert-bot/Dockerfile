# syntax=docker/dockerfile:1

FROM python:3.12-slim

RUN pip install --no-cache-dir "httpx>=0.28.0,<1.0" \
    && groupadd --system botuser \
    && useradd --system --gid botuser --create-home botuser

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Seoul

WORKDIR /app
COPY channels.py main.py ./
RUN chown -R botuser:botuser /app

USER botuser

CMD ["python", "main.py"]
