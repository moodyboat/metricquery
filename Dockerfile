FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY metricquery/ metricquery/
COPY scripts/seed_demo.py scripts/seed_demo.py
CMD ["python", "-m", "metricquery", "serve", "--host", "0.0.0.0"]
