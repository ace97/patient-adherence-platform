FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY generate_events.py .

# Defaults can be overridden at runtime
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "generate_events.py"]
CMD ["--bootstrap-servers", "kafka:9092", "--rate", "50"]
