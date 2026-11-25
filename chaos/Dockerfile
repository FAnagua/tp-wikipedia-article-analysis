FROM python:3-alpine

WORKDIR /app

RUN apk add --no-cache docker-cli
RUN pip3 install PyYAML

COPY main.py .

ENTRYPOINT ["python3", "main.py"]
