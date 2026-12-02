# Celery with Redis as both broker and result backend, from PyPI at pinned
# versions: requirements.txt pins every package, dependencies included.
FROM python:3.13.18-slim
RUN useradd --create-home app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --no-deps -r requirements.txt
COPY tasks.py main.py ./
USER app
CMD ["python", "-u", "main.py"]
