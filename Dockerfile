FROM debian:bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH"

RUN apt-get update && apt-get install -y --no-install-recommends \
      python3 python3-venv python3-tk tk \
      libx11-6 libxext6 libxrender1 libxinerama1 libxi6 libxcursor1 \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv "$VIRTUAL_ENV"

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto ./proto
COPY src ./src
COPY tests ./tests

RUN python -m grpc_tools.protoc \
      -I./proto \
      --python_out=./src \
      --grpc_python_out=./src \
      ./proto/file_service.proto

RUN mkdir -p /app/storage /app/downloads
ENV FILESERVER_STORAGE=/app/storage \
    FILESERVER_ADDRESS=127.0.0.1:50051

EXPOSE 50051
CMD ["python", "src/server.py", "--host", "0.0.0.0"]
