import asyncio

from bmkg_streaming_data.consumer import consume_and_store
from bmkg_streaming_data.producer import worker

source_url = [
    "31.01.01.1001",
    "31.71.01.1001",
    "31.72.01.1001",
    "31.73.01.1001",
    "31.74.01.1001",
    "31.75.01.1001",
    "32.01.01.1001",
    "32.16.01.1001",
    "32.71.01.1001",
    "32.75.01.1001",
    "32.76.01.1001",
    "36.03.01.1001",
    "36.71.01.1001",
    "36.74.01.1001",
]

based_url = "https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4={}"

NUM_WORKERS = 3
POLL_INTERVAL = 60


def distribute_urls(urls: list[str], num_workers: int) -> list[list[str]]:
    """Distribute URLs evenly across workers."""
    url_lists = [[] for _ in range(num_workers)]
    for i, url in enumerate(urls):
        url_lists[i % num_workers].append(url)
    return url_lists


async def main():
    """Start worker pool and consumer."""
    print("="*60)
    print("🚀 BMKG Live Data System")
    print(f"   Workers: {NUM_WORKERS} | URLs: {len(source_url)}")
    print(f"   Poll interval: {POLL_INTERVAL}s | Rate limit: 15 req/min")
    print("="*60)

    urls = [based_url.format(loc) for loc in source_url]
    distributed_urls = distribute_urls(urls, NUM_WORKERS)

    worker_tasks = [
        asyncio.create_task(
            worker(worker_id=i, urls=url_list, poll_interval=POLL_INTERVAL)
        )
        for i, url_list in enumerate(distributed_urls)
    ]

    consumer_task = asyncio.create_task(consume_and_store())

    try:
        await asyncio.gather(*worker_tasks, consumer_task)
    except KeyboardInterrupt:
        print("\n⏹️ Shutting down...")


if __name__ == "__main__":
    asyncio.run(main())
