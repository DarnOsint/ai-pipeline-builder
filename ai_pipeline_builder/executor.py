"""
PipelineExecutor — drives step execution (sequential, parallel, async) and captures traces.
"""

from __future__ import annotations

import asyncio
import time
import traceback
from typing import Any, Dict, List, Optional

from .context import PipelineContext
from .step import Step, StepError


class TraceEntry:
    """A record of a single step execution."""

    def __init__(
        self,
        step_name: str,
        step_type: str,
        status: str,
        duration_s: float,
        error: Optional[str] = None,
        output_keys: Optional[List[str]] = None,
    ) -> None:
        self.step_name = step_name
        self.step_type = step_type
        self.status = status          # "ok" | "error" | "skipped"
        self.duration_s = duration_s
        self.error = error
        self.output_keys = output_keys or []

    def __repr__(self) -> str:  # pragma: no cover
        return (
            f"TraceEntry(step={self.step_name!r}, status={self.status!r}, "
            f"duration={self.duration_s:.4f}s)"
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "step_name": self.step_name,
            "step_type": self.step_type,
            "status": self.status,
            "duration_s": round(self.duration_s, 6),
            "error": self.error,
            "output_keys": self.output_keys,
        }


class PipelineExecutor:
    """
    Drives execution of a sequence of :class:`~ai_pipeline_builder.step.Step` objects
    against a shared :class:`~ai_pipeline_builder.context.PipelineContext`.

    Features
    --------
    - **Sequential execution** via :meth:`execute`.
    - **Parallel execution** via :meth:`execute_parallel` (asyncio gather).
    - **Error handling** via :meth:`handle_error` (override to customise).
    - **Execution tracing** via :meth:`get_trace`.
    """

    def __init__(self) -> None:
        self._trace: List[TraceEntry] = []

    # ------------------------------------------------------------------
    # Sequential execution
    # ------------------------------------------------------------------

    def execute(self, steps: List[Step], context: PipelineContext) -> PipelineContext:
        """
        Execute *steps* one by one against *context*.

        Each step's return value (if a dict) is merged into the context before
        the next step runs.  A :class:`StepError` will call :meth:`handle_error`;
        if that re-raises, execution stops.

        Args:
            steps:   Ordered list of steps to run.
            context: Shared pipeline context (mutated in-place).

        Returns:
            The mutated *context* after all steps have run.
        """
        self._trace.clear()

        for step in steps:
            t0 = time.perf_counter()
            try:
                result = step.execute(context)
                elapsed = time.perf_counter() - t0

                output_keys: List[str] = []
                if isinstance(result, dict):
                    context.merge(result)
                    output_keys = list(result.keys())
                elif result is False:
                    # A filter step returned False — stop the pipeline
                    self._trace.append(
                        TraceEntry(step.name, step.step_type, "skipped", elapsed)
                    )
                    break

                self._trace.append(
                    TraceEntry(step.name, step.step_type, "ok", elapsed, output_keys=output_keys)
                )

            except StepError as exc:
                elapsed = time.perf_counter() - t0
                entry = TraceEntry(
                    step.name,
                    step.step_type,
                    "error",
                    elapsed,
                    error=str(exc),
                )
                self._trace.append(entry)
                self.handle_error(exc, step, context)

        return context

    # ------------------------------------------------------------------
    # Async sequential execution
    # ------------------------------------------------------------------

    async def execute_async(
        self, steps: List[Step], context: PipelineContext
    ) -> PipelineContext:
        """Async variant of :meth:`execute`."""
        self._trace.clear()

        for step in steps:
            t0 = time.perf_counter()
            try:
                result = await step.execute_async(context)
                elapsed = time.perf_counter() - t0

                output_keys: List[str] = []
                if isinstance(result, dict):
                    context.merge(result)
                    output_keys = list(result.keys())
                elif result is False:
                    self._trace.append(
                        TraceEntry(step.name, step.step_type, "skipped", elapsed)
                    )
                    break

                self._trace.append(
                    TraceEntry(step.name, step.step_type, "ok", elapsed, output_keys=output_keys)
                )

            except StepError as exc:
                elapsed = time.perf_counter() - t0
                entry = TraceEntry(
                    step.name,
                    step.step_type,
                    "error",
                    elapsed,
                    error=str(exc),
                )
                self._trace.append(entry)
                self.handle_error(exc, step, context)

        return context

    # ------------------------------------------------------------------
    # Parallel execution
    # ------------------------------------------------------------------

    async def execute_parallel(
        self, steps: List[Step], context: PipelineContext
    ) -> PipelineContext:
        """
        Execute *steps* concurrently using :func:`asyncio.gather`.

        All steps receive the **same** context snapshot at the moment
        :meth:`execute_parallel` is called; their results are merged into the
        live context after all tasks complete.  Steps that raise are recorded in
        the trace; non-raising results are merged in list order.

        Args:
            steps:   Steps to run concurrently.
            context: Shared pipeline context.

        Returns:
            The mutated *context* with all step outputs merged.
        """
        snapshot = context.snapshot()

        async def _run(step: Step) -> tuple:
            t0 = time.perf_counter()
            try:
                # Each parallel step gets a *copy* of the context so they
                # don't interfere with each other during execution.
                local_ctx = PipelineContext(snapshot)
                result = await step.execute_async(local_ctx)
                elapsed = time.perf_counter() - t0
                return step, result, elapsed, None
            except StepError as exc:
                elapsed = time.perf_counter() - t0
                return step, None, elapsed, exc

        outcomes = await asyncio.gather(*[_run(s) for s in steps], return_exceptions=False)

        for step, result, elapsed, exc in outcomes:
            if exc is not None:
                entry = TraceEntry(
                    step.name, step.step_type, "error", elapsed, error=str(exc)
                )
                self._trace.append(entry)
                self.handle_error(exc, step, context)
            else:
                output_keys: List[str] = []
                if isinstance(result, dict):
                    context.merge(result)
                    output_keys = list(result.keys())
                self._trace.append(
                    TraceEntry(step.name, step.step_type, "ok", elapsed, output_keys=output_keys)
                )

        return context

    # ------------------------------------------------------------------
    # Error handling (override in subclass to customise)
    # ------------------------------------------------------------------

    def handle_error(
        self, exc: StepError, step: Step, context: PipelineContext
    ) -> None:
        """
        Called when a step raises a :class:`StepError`.

        The default implementation re-raises the exception, halting the
        pipeline.  Override this method to implement custom recovery logic
        (e.g., logging, fallback values, continuing past errors).

        Args:
            exc:     The :class:`StepError` that was raised.
            step:    The step that failed.
            context: The current pipeline context.
        """
        raise exc

    # ------------------------------------------------------------------
    # Tracing
    # ------------------------------------------------------------------

    def get_trace(self) -> List[TraceEntry]:
        """
        Return the execution trace from the most recent :meth:`execute` call.

        Returns:
            A list of :class:`TraceEntry` objects in execution order.
        """
        return list(self._trace)

    def print_trace(self) -> None:  # pragma: no cover
        """Pretty-print the execution trace to stdout."""
        print("=" * 60)
        print("Execution Trace")
        print("=" * 60)
        total = 0.0
        for entry in self._trace:
            status_icon = {"ok": "✓", "error": "✗", "skipped": "⊘"}.get(entry.status, "?")
            print(
                f"  {status_icon} [{entry.step_type:12s}] {entry.name:<30s} "
                f"{entry.duration_s * 1000:8.2f} ms"
            )
            if entry.error:
                print(f"      ERROR: {entry.error}")
            total += entry.duration_s
        print("-" * 60)
        print(f"  Total: {total * 1000:.2f} ms  |  Steps: {len(self._trace)}")
        print("=" * 60)
