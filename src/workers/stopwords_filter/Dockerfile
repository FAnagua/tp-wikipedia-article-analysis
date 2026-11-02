FROM python:3-alpine

WORKDIR /app

RUN pip3 install pika nltk

RUN python3 -c "import nltk; nltk.download('stopwords')"

COPY common ./common
COPY workers/stopwords_filter .

ENTRYPOINT ["python3", "main.py"]