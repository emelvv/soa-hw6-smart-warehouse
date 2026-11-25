FROM python:3.12-slim

WORKDIR /work
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY schemas schemas
COPY scripts scripts
CMD ["python", "-m", "app.main"]
