FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY wal.py store.py cli.py ./

ENTRYPOINT ["python", "cli.py"]
CMD ["stats", "--wal", "/app/kv.wal"]