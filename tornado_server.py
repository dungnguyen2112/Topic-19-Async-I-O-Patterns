# tornado_server.py - Tornado Web Server Demo
import tornado.ioloop
import tornado.web
import tornado.options
import json
import time
import asyncio
from datetime import datetime

# Server configuration
HOST = "127.0.0.1"
PORT = 8081

# Các biến đếm để chứng minh xử lý đồng thời
active_connections = 0
total_requests = 0
start_time = time.time()


class BaseHandler(tornado.web.RequestHandler):
    """Base handler với các method tiện ích"""
    
    def set_default_headers(self):
        self.set_header("Content-Type", "application/json; charset=UTF-8")
        self.set_header("Access-Control-Allow-Origin", "*")
        self.set_header("Access-Control-Allow-Headers", "Content-Type")
        self.set_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
    
    def prepare(self):
        global total_requests, active_connections
        total_requests += 1
        active_connections += 1
        
    def on_finish(self):
        global active_connections
        active_connections -= 1


class MainHandler(BaseHandler):
    """Handler cho root endpoint /"""
    
    async def get(self):
        uptime = time.time() - start_time
        response = {
            "status": "ok",
            "message": "🌪️ Tornado Server đang chạy!",
            "uptime": f"{uptime:.2f}s",
            "total_requests": total_requests,
            "active_connections": active_connections,
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        self.write(response)


class HelloHandler(BaseHandler):
    """Handler cho /hello endpoint"""
    
    async def get(self):
        name = self.get_argument("name", "World")
        response = {
            "status": "ok",
            "message": f"Xin chào, {name}! 👋",
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "request_id": total_requests
        }
        self.write(response)


class ApiDataHandler(BaseHandler):
    """Handler cho /api/data endpoint"""
    
    async def get(self):
        # Simulate some data processing
        await asyncio.sleep(0.01)  # Small delay to simulate work
        
        response = {
            "status": "ok",
            "data": {
                "items": [
                    {"id": i, "name": f"Item {i}", "value": i * 10}
                    for i in range(1, 6)
                ],
                "total": 5,
                "page": 1
            },
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "processing_time": "0.01s"
        }
        self.write(response)


class StatusHandler(BaseHandler):
    """Handler cho /status endpoint"""
    
    async def get(self):
        uptime = time.time() - start_time
        response = {
            "status": "healthy",
            "server": "Tornado",
            "version": tornado.version,
            "uptime": f"{uptime:.2f}s",
            "statistics": {
                "total_requests": total_requests,
                "active_connections": active_connections,
                "requests_per_second": total_requests / uptime if uptime > 0 else 0
            },
            "endpoints": ["/", "/hello", "/api/data", "/status"],
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        self.write(response)


class SleepHandler(BaseHandler):
    """Handler cho /sleep endpoint để test async behavior"""
    
    async def get(self):
        seconds = float(self.get_argument("seconds", "1.0"))
        if seconds > 10:  # Giới hạn thời gian sleep
            seconds = 10
            
        await asyncio.sleep(seconds)
        
        response = {
            "status": "ok",
            "message": f"Đã sleep {seconds} giây 😴",
            "slept_seconds": seconds,
            "timestamp": datetime.utcnow().isoformat() + "Z"
        }
        self.write(response)


def make_app():
    """Tạo Tornado application với các routes"""
    return tornado.web.Application([
        (r"/", MainHandler),
        (r"/hello", HelloHandler),
        (r"/api/data", ApiDataHandler),
        (r"/status", StatusHandler),
        (r"/sleep", SleepHandler),
    ], debug=True)


async def main():
    """Main function để start server"""
    global start_time
    start_time = time.time()
    
    app = make_app()
    app.listen(PORT, HOST)
    
    print("=" * 60)
    print(f"🌪️  TORNADO SERVER STARTED")
    print(f"📡 Listening on http://{HOST}:{PORT}")
    print(f"🚀 Sẵn sàng xử lý requests đồng thời!")
    print("=" * 60)
    print(f"📍 Available endpoints:")
    print(f"   • GET /          - Server info")
    print(f"   • GET /hello     - Hello endpoint")
    print(f"   • GET /api/data  - API data endpoint")
    print(f"   • GET /status    - Server status")
    print(f"   • GET /sleep     - Sleep test endpoint")
    print("=" * 60)
    print("Nhấn Ctrl+C để dừng server...")
    
    # Start the event loop
    await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        tornado.ioloop.IOLoop.current().run_sync(main)
    except KeyboardInterrupt:
        print("\n🛑 Server stopped by user")
        print("👋 Goodbye!")