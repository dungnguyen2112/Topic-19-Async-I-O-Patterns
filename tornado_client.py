# tornado_client.py - Demo Xử lý Đồng thời Cao với Tornado Server
import argparse
import asyncio
import aiohttp
import time
from typing import Optional

HOST = "127.0.0.1"
PORT = 8081
MAX_CONCURRENCY = 2000
DEFAULT_BATCH_SIZE = 2000
DEFAULT_RETRIES = 2
DEFAULT_CLIENTS = 10000
DEFAULT_MODE = "get"

# Các endpoint để test Tornado server
ENDPOINTS = [
    "/",
    "/sleep?seconds=0.05"
]

MODE_CHOICES = ("get", "sleep", "data")


def make_url_supplier(mode: str):
    """Tạo supplier URL dựa trên mode"""
    base_url = f"http://{HOST}:{PORT}"
    if mode == "get":
        return lambda _client_id: f"{base_url}/"
    if mode == "sleep":
        return lambda client_id: f"{base_url}/sleep?seconds=0.05"
    return lambda _client_id: f"{base_url}/data"


async def single_client(client_id, url_supplier, session: aiohttp.ClientSession, mode: str = "get"):
    """Một client gửi một yêu cầu HTTP và đo thời gian thực hiện"""
    try:
        start_time = time.time()
        
        # Tạo URL cho request
        url = url_supplier(client_id)
        
        if(mode == "data"):
            async with session.post(url, json={"message": "abc"}) as response:
                content = await response.text()
                # print(content)
                total_time = time.time() - start_time
                
                print(f"Client {client_id:5d}: {response.status} | URL: {url} | Time: {total_time:.3f}s | Length: {len(content)}")
                return total_time
        else:
            async with session.get(url) as response:
                content = await response.text()
                # print(content)
                total_time = time.time() - start_time
                
                print(f"Client {client_id:5d}: {response.status} | URL: {url} | Time: {total_time:.3f}s | Length: {len(content)}")
                return total_time
        
    except Exception as e:
        print(f"Client {client_id:5d}: ERROR - {e}")
        return None


async def run_with_retries(
    client_id: int,
    url_supplier,
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    max_retries: int,
    mode: str = "get"
) -> Optional[float]:
    attempt = 0
    while attempt <= max_retries:
        attempt += 1
        async with semaphore:
            result = await single_client(client_id, url_supplier, session, mode)
        if result is not None:
            return result
        if attempt <= max_retries:
            await asyncio.sleep(min(0.05 * attempt, 0.5))
    return None


async def concurrent_test(
    num_clients=50,
    mode: str = "get",
    batch_size: Optional[int] = None,
    max_retries: int = DEFAULT_RETRIES,
    max_concurrency: int = MAX_CONCURRENCY,
):
    """Kiểm tra với nhiều clients đồng thời để chứng minh khả năng xử lý cao của Tornado"""
    url_supplier = make_url_supplier(mode)
    print(f"🌪️ Bắt đầu {num_clients} clients đồng thời với Tornado...")
    print(f"📡 Kết nối tới {HOST}:{PORT}")
    print("=" * 80)
    
    start_time = time.time()
    
    effective_batch = batch_size or num_clients
    semaphore = asyncio.Semaphore(min(max_concurrency, effective_batch))
    results = []

    # Sử dụng session chung cho tất cả requests
    async with aiohttp.ClientSession() as session:
        for batch_start in range(1, num_clients + 1, effective_batch):
            batch_end = min(batch_start + effective_batch, num_clients + 1)
            batch_range = range(batch_start, batch_end)
            tasks = [
                run_with_retries(client_id, url_supplier, session, semaphore, max_retries, mode)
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
    print(f"📊 KẾT QUẢ KIỂM TRA ĐỒNG THỜI TORNADO:")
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
    parser = argparse.ArgumentParser(description="Tornado high-concurrency client tester")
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
        help=f"Kiểu request: mix, get, hello, api (mặc định: {DEFAULT_MODE})",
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
