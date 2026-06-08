FROM ghcr.io/laude-institute/t-bench/python-3-13:20250620

RUN pip install pytest==8.4.2

WORKDIR /app

COPY wal_queue.py /app/wal_queue.py

RUN mkdir -p /app/data

COPY queue.wal /app/data/queue.wal
