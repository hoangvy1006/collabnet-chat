# CollabNet server. Client chạy trên máy người dùng (bản đóng gói hoặc `python -m client.main`).
#   docker build -t collabnet-server .
#   docker run -d --name collabnet -p 9000:9000/tcp -p 9000:9000/udp -v collabnet-data:/data collabnet-server
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY backend/common ./common
COPY backend/server ./server

# Chạy bằng user thường; /data chứa khoá định danh của server, tài khoản và lịch sử SQLite.
RUN useradd --system --uid 10001 collabnet && mkdir /data && chown collabnet /data
USER collabnet
VOLUME ["/data"]

EXPOSE 9000/tcp 9000/udp
# Beacon tìm server trong LAN dùng broadcast UDP, không đi qua mạng bridge của Docker: tắt ở đây,
# bật lại khi chạy với --network host (xem docker-compose.yml).
ENTRYPOINT ["python", "-m", "server.server", "--host", "0.0.0.0", "--port", "9000", "--data-dir", "/data"]
CMD ["--no-beacon"]
