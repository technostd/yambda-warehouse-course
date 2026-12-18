FROM python:3.12.10-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps bash && rm -rf /var/lib/apt/lists/*
# Hadoop needs a passwd entry when Compose runs with the owner's numeric UID.
ARG APP_UID=1000
ARG APP_GID=1000
RUN if ! getent group "$APP_GID" >/dev/null; then groupadd -g "$APP_GID" warehouse; fi \
 && if ! getent passwd "$APP_UID" >/dev/null; then useradd --no-create-home -d /tmp -u "$APP_UID" -g "$APP_GID" warehouse; fi
ENV HOME=/tmp
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY manifest.json source.py warehouse.py spark_ingest.py ./
USER 65534:65534
ENTRYPOINT ["python"]
