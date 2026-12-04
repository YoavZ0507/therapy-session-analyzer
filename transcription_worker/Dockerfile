FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt /tmp/requirements-shared.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements-shared.txt

COPY shared/ ./shared/
COPY project_models.py ./
COPY transcription_worker/ ./transcription_worker/

CMD ["python", "-m", "transcription_worker"]
