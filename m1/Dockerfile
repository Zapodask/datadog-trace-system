FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto/service.proto proto/
RUN python -m grpc_tools.protoc \
  -I./proto \
  --python_out=./proto \
  --grpc_python_out=./proto \
  service.proto

COPY app.py .

EXPOSE 8000

CMD ["ddtrace-run", "gunicorn", "--bind", "0.0.0.0:8000", "app:app"]
