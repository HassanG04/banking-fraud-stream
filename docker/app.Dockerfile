FROM python:3.11-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir kafka-python==2.2.15 pymongo==4.11.3
COPY app/ ./
ENV PYTHONUNBUFFERED=1
