FROM python:3.10-slim
RUN apt-get update && apt-get install -y librdkafka-dev gcc
RUN pip install confluent-kafka mysql-connector-python
WORKDIR /app
COPY main.py .
ENTRYPOINT ["python", "main.py"]

