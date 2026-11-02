FROM python:3-alpine

WORKDIR /app

RUN pip3 install pika

COPY common ./common
COPY workers/word_aggregator .

ENTRYPOINT ["python3", "main.py"]