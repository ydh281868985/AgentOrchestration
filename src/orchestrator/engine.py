"""Orchestration Engine — Core execution and coordination logic."""

import asyncio
import logging
import traceback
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
    CANCELLED = "cancelled"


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
        self._task_errors: Dict[str, str] = {}
        self._parent_map: Dict[str, str] = {}
        self._workflow_blocked: Dict[str, bool] = {}

    def register_hook(self, event: str, callback: Callable) -> None:
        if event in self._hooks:
            self._hooks[event].append(callback)

    def cancel_task(self, task_id: str) -> bool:
        """Cancel a task and propagate cancellation to all children."""
        if task_id not in self._task_status:
            return False
        
        self._task_status[task_id] = TaskStatus.CANCELLED
        self._task_errors[task_id] = "Cancelled by orchestrator"
        logger.info(f"Task {task_id} cancelled, propagating to children")

        # Propagate cancellation to children — children must NOT retry
        for child_id, parent in list(self._parent_map.items()):
            if parent == task_id and self._task_status.get(child_id) != TaskStatus.CANCELLED:
                self.cancel_task(child_id)
        return True

    async def start(self) -> None:
        self._running = True
        logger.info("Orchestration engine started")
        while self._running:
            task = await self.scheduler.dequeue()
            if task:
                asyncio.create_task(self._execute_task(task))
            await asyncio.sleep(0.1)

    def stop(self) -> None:
        """Stop engine, recording failure reasons for all in-flight tasks."""
        self._running = False
        for task_id, status in list(self._task_status.items()):
            if status == TaskStatus.RUNNING:
                self._task_status[task_id] = TaskStatus.FAILED
                self._task_errors[task_id] = (
                    f"Engine shutdown at {asyncio.get_event_loop().time()}: "
                    f"worker stopped while task was RUNNING"
                )
                logger.warning(
                    f"Task {task_id} failed: engine shutdown during execution"
                )
        logger.info("Orchestration engine stopped")

    def _is_parent_cancelled(self, task_id: str) -> bool:
        """Check if any ancestor was cancelled."""
        current = task_id
        visited = set()
        while current in self._parent_map and current not in visited:
            visited.add(current)
            parent = self._parent_map[current]
            if self._task_status.get(parent) == TaskStatus.CANCELLED:
                return True
            current = parent
        return False

    def _is_downstream_blocked(self, task_id: str) -> bool:
        """Check if a partial rollback has blocked downstream execution."""
        workflow_id = self._parent_map.get(task_id)
        if workflow_id and self._workflow_blocked.get(workflow_id):
            return True
        return False

    async def _execute_task(self, task: Dict[str, Any]) -> None:
        task_id = task["id"]
        agent_id = task["target_agent"]
        parent_id = task.get("parent_id")
        workflow_id = task.get("workflow_id", parent_id)
        logger.info(f"Executing task {task_id} on agent {agent_id}")

        if parent_id:
            self._parent_map[task_id] = parent_id

        self._task_status[task_id] = TaskStatus.RUNNING

        # #1128: Avoid child retry after parent cancel
        if self._is_parent_cancelled(task_id):
            logger.warning(f"Task {task_id}: parent cancelled, skipping execution")
            self._task_status[task_id] = TaskStatus.CANCELLED
            self._task_errors[task_id] = "Parent task was cancelled"
            return

        # #955: Block downstream after partial rollback
        if self._is_downstream_blocked(task_id):
            logger.warning(f"Task {task_id}: downstream blocked by partial rollback")
            self._task_status[task_id] = TaskStatus.FAILED
            self._task_errors[task_id] = "Downstream blocked after partial rollback"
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

            self._task_status[task_id] = TaskStatus.SUCCESS
            for hook in self._hooks["post_execute"]:
                await hook(task, result)
            logger.info(f"Task {task_id} completed successfully")

        except Exception as e:
            # #882: Record failure reason before worker shutdown
            tb = traceback.format_exc()
            self._task_status[task_id] = TaskStatus.FAILED
            self._task_errors[task_id] = f"{type(e).__name__}: {e}"
            logger.error(
                f"Task {task_id} failed: {e}\n"
                f"  Agent: {agent_id}\n"
                f"  Error: {self._task_errors[task_id]}"
            )

            # #955: Block downstream after partial rollback failure
            if workflow_id and task.get("rollback_on_failure"):
                self._workflow_blocked[workflow_id] = True
                logger.warning(
                    f"Workflow {workflow_id} blocked: partial rollback after "
                    f"task {task_id} failure"
                )

            for hook in self._hooks["on_error"]:
                await hook(task, e)

    async def _run_agent_task(self, agent, task: Dict[str, Any]) -> Any:
        handler = task.get("handler")
        if handler:
            loop = asyncio.get_event_loop()
            return await loop.run_in_executor(self.executor, handler)
        return None

    def get_task_status(self, task_id: str) -> Optional[str]:
        return self._task_status.get(task_id)

    def get_task_error(self, task_id: str) -> Optional[str]:
        """#882: Get the failure reason recorded before worker shutdown."""
        return self._task_errors.get(task_id)
