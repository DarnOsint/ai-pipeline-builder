"""
Step — the atomic unit of work in an AI pipeline.
"""

from __future__ import annotations

import asyncio
import functools
import time
from typing import Any, Callable, Dict, Optional

from pydantic import BaseModel, ConfigDict, Field


class StepError(Exception):
    """Raised when a step fails after exhausting all retry attempts."""

    def __init__(self, step_name: str, cause: Exception) -> None:
        super().__init__(f"Step '{step_name}' failed: {cause}")
        self.step_name = step_name
        self.cause = cause


class Step(BaseModel):
    """
    An atomic, composable unit of work in a pipeline.

    A step wraps a callable (*func*) and adds:
    - **input_map**: remaps context keys to keyword arguments before calling *func*.
    - **output_map**: remaps keys in the dict returned by *func* before merging into context.
    - **retry**: number of additional attempts if the step raises an exception.
    - **timeout**: maximum wall-clock seconds to wait for *func* to complete.
    - **step_type**: informational label (e.g. ``"transform"``, ``"llm_call"``).

    The callable signature must be::

        def func(context: PipelineContext, **kwargs) -> Optional[Dict[str, Any]]

    If *input_map* is provided the remapped kwargs are passed as keyword arguments.
    The return value (if a dict) is merged into the context, applying *output_map*
    key renames first.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    func: Callable
    input_map: Dict[str, str] = Field(default_factory=dict)
    output_map: Dict[str, str] = Field(default_factory=dict)
    retry: int = Field(default=0, ge=0)
    timeout: Optional[float] = Field(default=None, gt=0)
    step_type: str = "generic"

    # ------------------------------------------------------------------
    # Execution helpers
    # ------------------------------------------------------------------

    def _build_kwargs(self, context) -> Dict[str, Any]:
        """Build keyword arguments for *func* from context + input_map."""
        return {arg_key: context.get(ctx_key) for arg_key, ctx_key in self.input_map.items()}

    def _apply_output_map(self, result: Dict[str, Any]) -> Dict[str, Any]:
        """Apply output_map renaming to the dict returned by *func*."""
        if not self.output_map:
            return result
        renamed: Dict[str, Any] = {}
        for func_key, ctx_key in self.output_map.items():
            if func_key in result:
                renamed[ctx_key] = result[func_key]
        # Pass through keys not mentioned in output_map
        for k, v in result.items():
            if k not in self.output_map:
                renamed[k] = v
        return renamed

    def _invoke(self, context) -> Optional[Dict[str, Any]]:
        """Call *func* with the context and any mapped kwargs."""
        kwargs = self._build_kwargs(context)
        return self.func(context, **kwargs)

    # ------------------------------------------------------------------
    # Synchronous execution
    # ------------------------------------------------------------------

    def execute(self, context) -> Optional[Dict[str, Any]]:
        """
        Execute the step synchronously, honouring *retry* and *timeout*.

        Returns:
            The (possibly output-mapped) dict to merge into the context,
            or ``None`` if the step returned nothing.

        Raises:
            StepError: If all attempts fail.
        """
        last_exc: Optional[Exception] = None
        attempts = self.retry + 1

        for attempt in range(1, attempts + 1):
            try:
                if self.timeout is not None:
                    result = self._run_with_timeout_sync(context)
                else:
                    result = self._invoke(context)

                if isinstance(result, dict):
                    return self._apply_output_map(result)
                return result

            except StepError:
                raise
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if attempt < attempts:
                    # Simple linear back-off could be added here; keep it plain for now
                    continue

        raise StepError(self.name, last_exc)  # type: ignore[arg-type]

    def _run_with_timeout_sync(self, context) -> Any:
        """Run *_invoke* in a thread with a timeout using a simple thread join."""
        import threading

        result_holder: Dict[str, Any] = {}
        exc_holder: Dict[str, Exception] = {}

        def target():
            try:
                result_holder["value"] = self._invoke(context)
            except Exception as exc:  # noqa: BLE001
                exc_holder["exc"] = exc

        t = threading.Thread(target=target, daemon=True)
        t.start()
        t.join(timeout=self.timeout)

        if t.is_alive():
            raise TimeoutError(f"Step '{self.name}' exceeded timeout of {self.timeout}s")
        if "exc" in exc_holder:
            raise exc_holder["exc"]
        return result_holder.get("value")

    # ------------------------------------------------------------------
    # Asynchronous execution
    # ------------------------------------------------------------------

    async def execute_async(self, context) -> Optional[Dict[str, Any]]:
        """
        Execute the step asynchronously, honouring *retry* and *timeout*.

        Async callables are awaited directly; sync callables are offloaded to
        the default thread-pool executor so they don't block the event loop.
        """
        last_exc: Optional[Exception] = None
        attempts = self.retry + 1

        for attempt in range(1, attempts + 1):
            try:
                coro = self._invoke_async(context)
                if self.timeout is not None:
                    result = await asyncio.wait_for(coro, timeout=self.timeout)
                else:
                    result = await coro

                if isinstance(result, dict):
                    return self._apply_output_map(result)
                return result

            except asyncio.TimeoutError:
                raise TimeoutError(f"Step '{self.name}' exceeded timeout of {self.timeout}s")
            except StepError:
                raise
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if attempt < attempts:
                    await asyncio.sleep(0)  # yield control
                    continue

        raise StepError(self.name, last_exc)  # type: ignore[arg-type]

    async def _invoke_async(self, context) -> Any:
        """Await *func* if it is a coroutine function, otherwise run it in a thread."""
        kwargs = self._build_kwargs(context)
        if asyncio.iscoroutinefunction(self.func):
            return await self.func(context, **kwargs)
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            None, functools.partial(self.func, context, **kwargs)
        )

    # ------------------------------------------------------------------
    # Representation
    # ------------------------------------------------------------------

    def __repr__(self) -> str:  # pragma: no cover
        return (
            f"Step(name={self.name!r}, type={self.step_type!r}, "
            f"retry={self.retry}, timeout={self.timeout})"
        )
