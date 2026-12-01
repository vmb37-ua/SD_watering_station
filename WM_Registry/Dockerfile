FROM python:3.12-slim
WORKDIR /app

LABEL name="registry"

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PYTHONUNBUFFERED=1
EXPOSE 8443

CMD ["sh", "-c", "exec python -u WM_Registry.py ${PORT:-8443} --db ${DB_PATH:-/data/registry.db}"]
