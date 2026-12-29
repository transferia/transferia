FROM postgres:15.20-trixie
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-15-wal2json \
    && rm -rf /var/lib/apt/lists/*
