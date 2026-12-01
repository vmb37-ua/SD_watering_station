FROM python:3.12-slim
WORKDIR /app

LABEL name="weather"

COPY . .

ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "-u", "WM_W.py"]
