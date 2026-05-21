"""Task Scheduler — Priority-based task queuing and dispatch with per-tenant concurrency."""

import asyncio
import heapq
import time
from typing import Any, Dict, Optional
from uuid import uuid4


class PriorityQueue:
    def __init__(self):
        self._queue = []
        self._counter = 0

    def push(self, item: Any, priority: int = 0) -> None:
        heapq.heappush(self._queue, (-priority, self._counter, item))
        self._counter += 1

    def pop(self) -> Optional[Any]:
        if self._queue:
            return heapq.heappop(self._queue)[2]
        return None

    def peek(self) -> Optional[Any]:
        if self._queue:
            return self._queue[0][2]
        return None

    def __len__(self) -> int:
        return len(self._queue)


class TaskScheduler:
    def __init__(self, max_concurrent_per_tenant: int = 10):
        self._queues: Dict[str, PriorityQueue] = {}
        self._scheduled: Dict[str, float] = {}
        self._in_flight: Dict[str, Dict] = {}
        self._max_retries = 3
        self._max_concurrent_per_tenant = max_concurrent_per_tenant
        self._tenant_in_flight: Dict[str, int] = {}

    def _get_tenant(self, task: Dict) -> str:
        """Extract tenant identifier from task metadata."""
        return task.get("tenant", task.get("metadata", {}).get("tenant", "default"))

    def _check_tenant_concurrency(self, tenant: str) -> bool:
        """Check if tenant has capacity for another concurrent task."""
        current = self._tenant_in_flight.get(tenant, 0)
        return current < self._max_concurrent_per_tenant

    def _inc_tenant(self, tenant: str) -> None:
        self._tenant_in_flight[tenant] = self._tenant_in_flight.get(tenant, 0) + 1

    def _dec_tenant(self, tenant: str) -> None:
        current = self._tenant_in_flight.get(tenant, 0)
        if current > 0:
            self._tenant_in_flight[tenant] = current - 1
        if self._tenant_in_flight.get(tenant, 0) == 0:
            self._tenant_in_flight.pop(tenant, None)

    def enqueue(self, task: Dict, queue: str = "default", priority: int = 0) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        task["enqueued_at"] = time.time()
        task["retries"] = 0

        if queue not in self._queues:
            self._queues[queue] = PriorityQueue()
        self._queues[queue].push(task, priority)
        return task_id

    def schedule(self, task: Dict, delay: float, queue: str = "default", priority: int = 0) -> str:
        task_id = str(uuid4())
        task["id"] = task_id
        self._scheduled[task_id] = time.time() + delay
        return task_id

    async def dequeue(self, queue: str = "default", timeout: float = 1.0) -> Optional[Dict]:
        now = time.time()
        expired = [tid for tid, t in self._scheduled.items() if t <= now]
        for tid in expired:
            task_data = self._scheduled.pop(tid)
            if task_data:
                self.enqueue(task_data, queue)

        if queue in self._queues and len(self._queues[queue]) > 0:
            task = self._queues[queue].pop()
            if task:
                tenant = self._get_tenant(task)
                if not self._check_tenant_concurrency(tenant):
                    # Re-enqueue at front for retry on next dequeue
                    self._queues[queue].push(task, priority=1000)
                    return None
                self._inc_tenant(tenant)
                self._in_flight[task["id"]] = task
                return task
        return None

    def complete(self, task_id: str) -> bool:
        task = self._in_flight.pop(task_id, None)
        if task:
            self._dec_tenant(self._get_tenant(task))
            return True
        return False

    def fail(self, task_id: str, queue: str = "default") -> bool:
        task = self._in_flight.pop(task_id, None)
        if task:
            self._dec_tenant(self._get_tenant(task))
            task["retries"] += 1
            if task["retries"] < self._max_retries:
                self.enqueue(task, queue, priority=task.get("priority", 0))
                return True
        return False

    def get_tenant_load(self, tenant: str) -> int:
        """Return current concurrent task count for a tenant."""
        return self._tenant_in_flight.get(tenant, 0)
