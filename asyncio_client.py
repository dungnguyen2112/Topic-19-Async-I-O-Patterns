# client.py - Demo Xử lý Đồng thời Cao
import argparse
import asyncio
import json
import random
import time
from datetime import datetime
from typing import Any, Callable, Dict, Optional

HOST = "127.0.0.1"
PORT = 8888
MAX_CONCURRENCY = 2000
DEFAULT_BATCH_SIZE = 2000
DEFAULT_RETRIES = 2
DEFAULT_CLIENTS = 10000
DEFAULT_MODE = "time"

# Các lệnh mẫu để test tính đồng thời (thêm sleep commands để rõ ràng hơn)
COMMANDS = [
    {"action": "echo", "payload": "hello"},
    {"action": "reverse", "payload": "asyncio"},
    {"action": "time", "payload": None},
    {"action": "sleep", "payload": 0.5},  # ngắn hơn để kiểm tra nhiều hơn
    {"action": "sleep", "payload": 1.0},
    {"action": "sleep", "payload": 1.5},
    {"action": "sleep", "payload": 2.0},
]

MODE_CHOICES = ("mix", "time", "echo", "sleep")


def make_command_supplier(mode: str) -> Callable[[int], Dict[str, Any]]:
    if mode == "time":
        return lambda _client_id: {"action": "time", "payload": None}
    if mode == "echo":
        return lambda client_id: {"action": "echo", "payload": f"ping-{client_id}"}
    if mode == "sleep":
        return lambda _client_id: {"action": "sleep", "payload": 0.1}
    return lambda _client_id: random.choice(COMMANDS)

async def single_client(client_id, command_supplier: Callable[[int], Dict[str, Any]]):
    """Một client gửi một yêu cầu và đo thời gian thực hiện"""
    try:
        start_time = time.time()
        
        # Kết nối
        connect_start = time.time()
        reader, writer = await asyncio.open_connection(HOST, PORT)
        connect_time = time.time() - connect_start
        
        # Gửi yêu cầu
        cmd = command_supplier(client_id)
        message = json.dumps(cmd)
        
        send_start = time.time()
        writer.write(message.encode() + b"\n")
        await writer.drain()
        
        # Nhận phản hồi
        response = await reader.readline()
        total_time = time.time() - start_time
        
        result = json.loads(response.decode().strip())
        print(f"Client {client_id:5d}: {cmd['action']:7s} | Connect: {connect_time:.3f}s | Total: {total_time:.3f}s | Result: {result.get('result', 'N/A')}")

        writer.close()
        await writer.wait_closed()
        return total_time
        
    except Exception as e:
        print(f"Client {client_id:5d}: ERROR - {e}")
        return None


async def run_with_retries(
    client_id: int,
    command_supplier: Callable[[int], Dict[str, Any]],
    semaphore: asyncio.Semaphore,
    max_retries: int,
) -> Optional[float]:
    attempt = 0
    while attempt <= max_retries:
        attempt += 1
        async with semaphore:
            result = await single_client(client_id, command_supplier)
        if result is not None:
            return result
        if attempt <= max_retries:
            await asyncio.sleep(min(0.05 * attempt, 0.5))
    return None


async def concurrent_test(
    num_clients=50,
    mode: str = "mix",
    batch_size: Optional[int] = None,
    max_retries: int = DEFAULT_RETRIES,
    max_concurrency: int = MAX_CONCURRENCY,
):
    """Kiểm tra với nhiều clients đồng thời để chứng minh khả năng xử lý cao"""
    command_supplier = make_command_supplier(mode)
    print(f"🚀 Bắt đầu {num_clients} clients đồng thời...")
    print(f"📡 Kết nối tới {HOST}:{PORT}")
    print("=" * 80)
    
    start_time = time.time()
    
    effective_batch = batch_size or num_clients
    semaphore = asyncio.Semaphore(min(max_concurrency, effective_batch))
    results = []

    for batch_start in range(1, num_clients + 1, effective_batch):
        batch_end = min(batch_start + effective_batch, num_clients + 1)
        batch_range = range(batch_start, batch_end)
        tasks = [
            run_with_retries(client_id, command_supplier, semaphore, max_retries)
            for client_id in batch_range
        ]
        batch_results = await asyncio.gather(*tasks, return_exceptions=True)
        results.extend(batch_results)
 
    end_time = time.time()
    total_duration = end_time - start_time
    
    # Thống kê kết quả
    successful = [r for r in results if isinstance(r, (int, float)) and r is not None]
    failed = len(results) - len(successful)
    
    print("=" * 80)
    print(f"📊 KẾT QUẢ KIỂM TRA ĐỒNG THỜI ASYNCIO:")
    print(f"   Tổng số clients: {num_clients}")
    print(f"   Thành công: {len(successful)}")
    print(f"   Thất bại: {failed}")
    print(f"   Tổng thời gian: {total_duration:.3f}s")
    if successful:
        print(f"   Thời gian phản hồi trung bình: {sum(successful)/len(successful):.3f}s")
        print(f"   Thời gian phản hồi tối đa: {max(successful):.3f}s")
        print(f"   Thời gian phản hồi tối thiểu: {min(successful):.3f}s")
    print(f"   Yêu cầu/giây: {len(successful)/total_duration:.1f}")
    print("=" * 80)


def parse_args():
    parser = argparse.ArgumentParser(description="AsyncIO high-concurrency client tester")
    parser.add_argument(
        "--clients",
        type=int,
        default=DEFAULT_CLIENTS,
        help=f"Số lượng clients đồng thời sẽ được tạo (mặc định: {DEFAULT_CLIENTS})",
    )
    parser.add_argument(
        "--mode",
        choices=MODE_CHOICES,
        default=DEFAULT_MODE,
        help=f"Kiểu request: mix, time, echo, sleep (mặc định: {DEFAULT_MODE})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help="Số request thực thi mỗi đợt (mặc định: 2000)",
    )
    parser.add_argument(
        "--max-concurrency",
        type=int,
        default=MAX_CONCURRENCY,
        help="Giới hạn kết nối đồng thời (mặc định: 2000)",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=DEFAULT_RETRIES,
        help="Số lần thử lại khi gặp lỗi (mặc định: 2)",
    )
    return parser.parse_args()


async def main(num_clients: int, mode: str, batch_size: int, max_retries: int, max_concurrency: int):
    await concurrent_test(
        num_clients=num_clients,
        mode=mode,
        batch_size=batch_size,
        max_retries=max_retries,
        max_concurrency=max_concurrency,
    )


if __name__ == "__main__":
    args = parse_args()
    asyncio.run(
        main(
            num_clients=args.clients,
            mode=args.mode,
            batch_size=args.batch_size,
            max_retries=args.retries,
            max_concurrency=args.max_concurrency,
        )
    )
