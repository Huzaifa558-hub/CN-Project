FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 EXAM_DB=/var/lib/exam/exam.sqlite3
COPY *.py ./
COPY loadgen ./loadgen
COPY experiments ./experiments
COPY tests ./tests
COPY data/examples ./data/examples
CMD ["python", "server_threaded.py", "--host", "0.0.0.0"]
