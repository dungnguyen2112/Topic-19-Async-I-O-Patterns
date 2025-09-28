# server.py
import asyncio
import json
import time
from datetime import datetime

HOST = "127.0.0.1"
PORT = 8888

# Các biến đếm để chứng minh xử lý đồng thời
active_connections = 0
total_requests = 0
start_time = time.time()

async def process_request(request: dict) -> dict:
    """
    Xử lý logic yêu cầu đơn giản.
    request: dict có thể chứa "action" và "payload"
    """
    action = request.get("action")
    payload = request.get("payload")

    if action == "echo":
        return {"status": "ok", "result": payload}

    if action == "reverse":
        if isinstance(payload, str):
            return {"status": "ok", "result": payload[::-1]}
        return {"status": "error", "message": "payload must be string for reverse"}

    if action == "time":
        return {"status": "ok", "result": datetime.utcnow().isoformat() + "Z"}

    if action == "sleep":
        # cố tình sleep để chứng minh hành vi không bị chặn
        seconds = float(payload) if payload is not None else 1.0
        await asyncio.sleep(seconds)
        return {"status": "ok", "result": f"slept {seconds} seconds"}

    return {"status": "error", "message": f"unknown action: {action}"}


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    global active_connections, total_requests
    
    peer = writer.get_extra_info("peername")
    active_connections += 1
    print(f"[CONNECTED] {peer} | Active: {active_connections}")
    try:
        while True:
            # đọc một dòng (sử dụng JSON messages phân cách bằng newline)
            data = await reader.readline()
            if not data:
                # client đã đóng kết nối
                break

            raw = data.decode().strip()
            if not raw:
                continue

            try:
                req = json.loads(raw)
            except json.JSONDecodeError:
                resp = {"status": "error", "message": "invalid json"}
                writer.write((json.dumps(resp) + "\n").encode())
                await writer.drain()
                continue

            # Ghi log yêu cầu nhận được kèm thời gian
            total_requests += 1
            req_start = time.time()
            print(f"[RECV #{total_requests}] {peer} -> {req} | Active: {active_connections}")

            # Xử lý yêu cầu (có thể là async sleep để demo tính đồng thời)
            resp = await process_request(req)
            
            req_duration = time.time() - req_start
            # gửi phản hồi (kết thúc bằng newline)
            writer.write((json.dumps(resp) + "\n").encode())
            await writer.drain()
            print(f"[SENT #{total_requests}] {peer} <- {resp} | Duration: {req_duration:.3f}s")

    except asyncio.CancelledError:
        # server/task bị hủy — đóng một cách graceful
        print(f"[CANCELLED] handler for {peer}")
    except Exception as e:
        print(f"[ERROR] handler for {peer}: {e}")
    finally:
        active_connections -= 1
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        uptime = time.time() - start_time
        print(f"[DISCONNECTED] {peer} | Active: {active_connections} | Total reqs: {total_requests} | Uptime: {uptime:.1f}s")


async def main():
    server = await asyncio.start_server(handle_client, HOST, PORT)
    addr = ", ".join(str(sock.getsockname()) for sock in server.sockets)
    print(f"Đang chạy trên {addr}")

    async with server:
        # serve_forever sẽ chạy cho đến khi bị hủy (Ctrl+C)
        await server.serve_forever()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Server đã dừng thủ công")
