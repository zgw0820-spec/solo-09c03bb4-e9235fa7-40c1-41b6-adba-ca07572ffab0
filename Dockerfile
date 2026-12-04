FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app /app/app
COPY worker /app/worker

RUN mkdir -p /app/data/artifacts /app/data/stacks /app/data/reports \
    && chown -R 65534:65534 /app/data

ENV ARTIFACT_DIR=/app/data/artifacts \
    STACK_DIR=/app/data/stacks \
    REPORT_DIR=/app/data/reports \
    WORKER_PATH=/app/worker/verifier_worker.py \
    WORKER_PYTHON=python3

USER 65534:65534

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 \
    CMD python3 -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
