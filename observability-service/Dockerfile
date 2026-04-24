FROM python:3.9-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

RUN mkdir -p /app/logs

COPY app/ ./app/
COPY pravah_bridge.py .

EXPOSE 8080

CMD ["python", "pravah_bridge.py"]
