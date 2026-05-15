"""Mirror of ``clients/bun/test/test.ts`` as an end-to-end smoke test.

Add a batch of jobs, watch them go ``active`` via :class:`QueueEvents`, drain
them through a :class:`QueueWorker`, and finally print the resulting job
counts. Requires the proxy to be running on ``ws://localhost:8080`` with the
token ``1234``.
"""

from __future__ import annotations

import asyncio
import time

from bullmq_proxy_client import QueueClient, QueueEvents, QueueWorker

HOST = "ws://localhost:8080"
TOKEN = "1234"
QUEUE = "test queue"
NUM_JOBS = 10


async def main() -> None:
    client = QueueClient(HOST, QUEUE, TOKEN)
    events = QueueEvents(HOST, QUEUE, TOKEN)

    def on_active(job_id, *_):
        print("job active", job_id)

    events.on("active", on_active)
    await events.open(["active"])

    print(f"About to add {NUM_JOBS} jobs in parallel")
    start = time.monotonic()
    await asyncio.gather(
        *(client.add("test", {"foo": "bar", "jobIndex": j}) for j in range(NUM_JOBS))
    )
    print(f"Total time adding jobs: {(time.monotonic() - start) * 1000:.1f}ms")

    processed = asyncio.Event()
    counter = {"n": 0}

    async def processor(job):
        counter["n"] += 1
        if counter["n"] == NUM_JOBS:
            processed.set()
        return None

    worker = QueueWorker(HOST, QUEUE, TOKEN, processor, concurrency=20)
    proc_start = time.monotonic()
    await worker.open()
    await processed.wait()
    print(f"Total time processing jobs: {(time.monotonic() - proc_start) * 1000:.1f}ms")

    completed = await client.get_jobs("completed", 0, 100, True)
    print("Total Completed:", len(completed))

    counts = await client.get_job_counts()
    print("jobCounts", counts)

    await worker.close()
    await events.close()
    await client.close()


if __name__ == "__main__":
    asyncio.run(main())
