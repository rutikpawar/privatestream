FROM python:3.12-slim

# Print logs immediately instead of holding them in a buffer
ENV PYTHONUNBUFFERED=1
WORKDIR /app

# Install libraries first, so Docker can reuse this layer when only the code changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

# Run as a normal user, not root (a security point interviewers like)
RUN useradd --create-home --uid 10001 appuser
USER appuser

CMD ["python", "producer.py"]
