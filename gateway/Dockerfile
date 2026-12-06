# Build context: repository root (shares the contract validator).
FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY gateway/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# The same validator the agents use: one implementation of the contracts.
COPY agent/core/validator.py validator.py
COPY gateway/gateway.py .

EXPOSE 8765

CMD ["python", "gateway.py"]
