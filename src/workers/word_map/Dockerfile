FROM python:3-alpine
RUN pip3 install pika

COPY common ./common
COPY workers/word_map .

ENTRYPOINT ["python3", "main.py"]