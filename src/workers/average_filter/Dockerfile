FROM python:3-alpine

WORKDIR /app

RUN pip3 install pika

COPY common ./common
COPY workers/average_filter .

ENTRYPOINT ["python3", "main.py"]