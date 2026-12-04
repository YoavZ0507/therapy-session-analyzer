FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt /tmp/requirements-shared.txt
COPY analysis_worker/requirements.txt /tmp/requirements-analysis.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements-shared.txt -r /tmp/requirements-analysis.txt

COPY shared/ ./shared/
COPY project_models.py ./
COPY analysis_worker/ ./analysis_worker/

CMD ["python", "-m", "analysis_worker"]
