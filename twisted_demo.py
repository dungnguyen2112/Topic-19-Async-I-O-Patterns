# server_twisted.py
from twisted.internet import reactor, task, threads, defer, protocol
from twisted.internet.endpoints import TCP4ServerEndpoint, SSL4ServerEndpoint
from twisted.internet.interfaces import IPushProducer
from twisted.web.resource import Resource
from twisted.web.server import Site, NOT_DONE_YET
from twisted.web.http import Request
from twisted.python import log

import sys
log.startLogging(sys.stdout)  # log ra stdout cho demo

# ---------- HTTP HANDLERS (twisted.web) ----------

class Sleep(Resource):
    isLeaf = True
    def render_GET(self, request: Request):
        # /sleep?ms=50  -> non-blocking "delay"
        ms = int(request.args.get(b"ms", [b"50"])[0])
        d = task.deferLater(reactor, ms / 1000.0,
                            lambda: b'{"ok":true,"delay_ms":%d}\n' % ms)

        def done(body: bytes):
            if not request.finished:
                request.setHeader(b"content-type", b"application/json")
                request.write(body)
                request.finish()
        def cancel(_):
            if not request.finished:
                request.setResponseCode(499)  # client closed
                request.finish()

        # demo timeout 2s
        timeout_call = reactor.callLater(2.0, lambda: d.cancel())
        d.addBoth(lambda res: (timeout_call.active() and timeout_call.cancel()) or res)
        d.addCallback(done).addErrback(lambda f: cancel(f))
        return NOT_DONE_YET

class CPU(Resource):
    isLeaf = True
    # Hạn chế đồng thời để không "đập" CPU/thread pool
    sem = defer.DeferredSemaphore(tokens=8)  # tối đa 8 tác vụ CPU song song
    def render_GET(self, request: Request):
        n = int(request.args.get(b"n", [b"30"])[0])

        def cpu_block():
            a, b = 0, 1
            for _ in range(n * 200_000):
                a, b = b, (a + b) & 0xFFFFFFFF
            return b

        @defer.inlineCallbacks
        def run():
            # Giữ slot semaphore để hạn chế concurrency
            yield CPU.sem.acquire()
            try:
                # Đẩy CPU-bound sang thread pool
                res = yield threads.deferToThread(cpu_block)
                body = b'{"ok":true,"n":%d,"result":%d}\n' % (n, res)
                if not request.finished:
                    request.setHeader(b"content-type", b"application/json")
                    request.write(body)
                    request.finish()
            finally:
                CPU.sem.release()

        d = run()
        return NOT_DONE_YET

class Root(Resource):
    def __init__(self):
        super().__init__()
        self.putChild(b"sleep", Sleep())
        self.putChild(b"cpu", CPU())
    isLeaf = False

# ---------- TCP PROTOCOL (Echo) + Backpressure demo ----------

class EchoProducer(IPushProducer):
    """
    Một producer 'đẩy' dữ liệu ra socket, có thể bị pause/resume bởi Transport
    để minh hoạ backpressure (khi write buffer đầy).
    """
    def __init__(self, proto):
        self.proto = proto
        self.paused = False

    def pauseProducing(self):
        self.paused = True
        self.proto.log("Producer paused (backpressure)")

    def resumeProducing(self):
        self.paused = False
        self.proto.log("Producer resumed")
        # tiếp tục đẩy nếu còn hàng đợi
        self.proto.flush_queue()

    def stopProducing(self):
        self.paused = True
        self.proto.log("Producer stopped")

class EchoProtocol(protocol.Protocol):
    def connectionMade(self):
        self.queue = []               # hàng đợi tạm khi bị pause
        self.transport.registerProducer(EchoProducer(self), True)  # streaming producer
        self.log("Connected")

    def dataReceived(self, data: bytes):
        # Echo, nhưng tôn trọng backpressure: nếu producer đang pause, vào queue
        if self.transport.producer and self.transport.producer.paused:
            self.queue.append(data)
        else:
            self.transport.write(data)

    def flush_queue(self):
        while self.queue and not self.transport.producer.paused:
            chunk = self.queue.pop(0)
            self.transport.write(chunk)

    def connectionLost(self, reason):
        self.log(f"Disconnected: {reason.getErrorMessage()}")

    def log(self, msg):
        log.msg(f"[Echo] {msg}")

class EchoFactory(protocol.Factory):
    protocol = EchoProtocol

# ---------- BOOTSTRAP ----------

if __name__ == "__main__":
    # HTTP server (8080)
    site = Site(Root())
    TCP4ServerEndpoint(reactor, 8080, backlog=512).listen(site)

    # TCP Echo (9000)
    TCP4ServerEndpoint(reactor, 9000, backlog=1024).listen(EchoFactory())

    log.msg("HTTP: http://127.0.0.1:8080  (endpoints: /sleep?ms=50, /cpu?n=30)")
    log.msg("TCP Echo: 127.0.0.1:9000  (nc 127.0.0.1 9000)")
    reactor.run()
