FROM python:3-alpine

WORKDIR /app
COPY bully_entity .

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python3", "main.py"]