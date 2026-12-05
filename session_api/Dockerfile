FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt /tmp/requirements-shared.txt
COPY session_api/requirements.txt /tmp/requirements-session.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements-shared.txt -r /tmp/requirements-session.txt

COPY shared/ ./shared/
COPY project_models.py ./
COPY session_api/ ./session_api/

EXPOSE 8000
CMD ["python", "-m", "uvicorn", "session_api.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
