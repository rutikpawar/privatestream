FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

RUN useradd --create-home --uid 10001 appuser
USER appuser

EXPOSE 8080
# 0.0.0.0 = accept connections from outside the container (127.0.0.1 would only accept from inside)
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
