FROM python:3.12-slim
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingestor ./ingestor
COPY worker ./worker
COPY csv-simulator ./csv-simulator
COPY api ./api
COPY monitoring ./monitoring

ENV PYTHONUNBUFFERED=1

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python -c "import urllib.request as u; u.urlopen('http://localhost:8000/metrics')"

CMD ["python", "worker/worker.py"]
