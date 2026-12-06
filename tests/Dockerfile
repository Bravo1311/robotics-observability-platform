
FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements-dev.txt .

RUN pip install --no-cache-dir -r requirements-dev.txt

COPY contracts/ ./contracts/
COPY agent/ ./agent/
COPY tests/ ./tests/

CMD ["python", "-m", "pytest", "tests/", "-v"]
