FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bootstrap.sql load_sources.py extract_load.py ./
CMD ["python", "-u", "load_sources.py"]
