FROM python:3.9-slim

WORKDIR /app

# Copy requirements
COPY requirements.txt .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Create logs directory
RUN mkdir -p /app/logs

# Copy application
COPY app/ ./app/
COPY pravah_bridge.py .

# Expose port for bridge
EXPOSE 8080

# Default command
CMD ["python", "pravah_bridge.py"]
