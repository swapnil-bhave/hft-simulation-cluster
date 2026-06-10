FROM python:3.10-slim
RUN apt-get update && apt-get install -y librdkafka-dev gcc && rm -rf /var/lib/apt/lists/*
RUN pip install confluent-kafka
WORKDIR /app
COPY main.py .
ENTRYPOINT ["python", "main.py"]

