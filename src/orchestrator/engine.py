"""Orchestration Engine — Core execution and coordination logic."""

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional

from src.agent import AgentRegistry, AgentStatus
from src.orchestrator.scheduler import TaskScheduler

logger = logging.getLogger(__name__)


class TaskStatus:
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"


class OrchestrationEngine:
    def __init__(self, max_workers: int = 10, agent_timeout: int = 300):
        self.registry = AgentRegistry()
        self.scheduler = TaskScheduler()
        self.executor = ThreadPoolExecutor(max_workers=max_workers)
        self.agent_timeout = agent_timeout
        self._running = False
        self._hooks: Dict[str, List[Callable]] = {
            "pre_execute": [],
            "post_execute": [],
            "on_error": [],
            "on_complete": [],
        }
        self._task_status: Dict[str, str] = {}
        self._parent_map: Dict[str, str] = {}

    def register_hook(self, event: str, callback: Callable) -> None:
        if event in self._hooks:
            self._hooks[event].append(callback)

    async def start(self) -> None:
        self._running = True
        logger.info("Orchestration engine started")
        while self._running:
            task = await self.scheduler.dequeue()
            if task:
                asyncio.create_task(self._execute_task(task))
            await asyncio.sleep(0.1)

    def stop(self) -> None:
        self._running = False
        logger.info("Orchestration engine stopped")

    def _is_parent_failed(self, task_id: str) -> bool:
        """Check if any ancestor task has failed."""
        current = task_id
        visited = set()
        while current in self._parent_map and current not in visited:
            visited.add(current)
            parent = self._parent_map[current]
            if self._task_status.get(parent) == TaskStatus.FAILED:
                return True
            current = parent
        return False

    async def _execute_task(self, task: Dict[str, Any]) -> None:
        task_id = task["id"]
        agent_id = task["target_agent"]
        parent_id = task.get("parent_id")
        logger.info(f"Executing task {task_id} on agent {agent_id}")

        # Track parent-child relationship
        if parent_id:
            self._parent_map[task_id] = parent_id

        self._task_status[task_id] = TaskStatus.RUNNING

        # Check if parent already failed before executing
        if self._is_parent_failed(task_id):
            logger.warning(
                f"Task {task_id}: parent task already failed, skipping execution"
            )
            self._task_status[task_id] = TaskStatus.FAILED
            return

        for hook in self._hooks["pre_execute"]:
            await hook(task)

        try:
            agent = self.registry.get(agent_id)
            if not agent:
                raise ValueError(f"Agent {agent_id} not found")

            self.registry.update_status(agent_id, AgentStatus.RUNNING)
            result = await asyncio.wait_for(
                self._run_agent_task(agent, task),
                timeout=self.agent_timeout,
            )
            self.registry.update_status(agent_id, AgentStatus.PAUSED)

            # Preserve parent failure — child success does not override parent failure
            if self._is_parent_failed(task_id):
                logger.warning(
                    f"Task {task_id} succeeded but parent task failed. "
                    f"Marking as failed to preserve parent failure state."
                )
                self._task_status[task_id] = TaskStatus.FAILED
            else:
                self._task_status[task_id] = TaskStatus.SUCCESS
                for hook in self._hooks["post_execute"]:
                    await hook(task, result)
                logger.info(f"Task {task_id} completed successfully")

        except Exception as e:
            logger.error(f"Task {task_id} failed: {e}")
            self._task_status[task_id] = TaskStatus.FAILED

            # Propagate failure to all child tasks
            for child_id, parent in list(self._parent_map.items()):
                if parent == task_id:
                    self._task_status[child_id] = TaskStatus.FAILED
                    logger.info(
                        f"Child task {child_id} marked as failed "
                        f"due to parent {task_id} failure"
                    )

            for hook in self._hooks["on_error"]:
                await hook(task, e)

    async def _run_agent_task(self, agent, task: Dict[str, Any]) -> Any:
        """Execute a task on the given agent."""
        handler = task.get("handler")
        if handler:
            loop = asyncio.get_event_loop()
            return await loop.run_in_executor(self.executor, handler)
        return None

    def get_task_status(self, task_id: str) -> Optional[str]:
        return self._task_status.get(task_id)

    def get_child_tasks(self, parent_id: str) -> List[str]:
        return [cid for cid, pid in self._parent_map.items() if pid == parent_id]
