FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements-shared.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements-shared.txt

COPY shared/ ./shared/
COPY media_worker/ ./media_worker/

CMD ["python", "-m", "media_worker"]
