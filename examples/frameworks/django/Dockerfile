# Django, Channels, channels_redis and daphne from PyPI at pinned versions:
# requirements.txt pins every package, dependencies included.
FROM python:3.13.18-slim
RUN useradd --create-home app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --no-deps -r requirements.txt
COPY settings.py app.py main.py ./
USER app
ENV PYTHONPATH=/app DJANGO_SETTINGS_MODULE=settings
CMD ["python", "-u", "main.py"]
