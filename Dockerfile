FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    iproute2 \
    iptables \
    iputils-ping \
    procps \
    tcpdump \
    net-tools \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 EXAM_DB=/var/lib/exam/exam.sqlite3

COPY *.py ./
COPY loadgen ./loadgen
COPY experiments ./experiments
COPY labnet ./labnet
COPY tests ./tests
COPY data/examples ./data/examples

RUN sed -i 's/\r$//' /app/labnet/*.sh && chmod +x /app/labnet/*.sh

CMD ["python", "server_threaded.py", "--host", "0.0.0.0"]
