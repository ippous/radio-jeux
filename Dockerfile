FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY radiojeux ./radiojeux
COPY config.yaml ./config.yaml

ENV PYTHONUNBUFFERED=1 HOST=0.0.0.0 PORT=8765 HF_HOME=/models
VOLUME ["/app/data", "/models"]
EXPOSE 8765
CMD ["python", "-m", "radiojeux.app"]
