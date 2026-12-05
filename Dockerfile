# Pinned to Debian 12 (bookworm): newer slim images moved to Debian 13, which has
# no openjdk-17 package, and Spark 3.5 is supported on Java 17.
FROM python:3.11-slim-bookworm

# Spark 3.5 needs a Java 17 runtime; procps for psutil-friendly process info.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /work
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
