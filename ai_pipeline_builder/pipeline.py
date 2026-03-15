"""
Pipeline — the top-level orchestrator that owns steps and drives the executor.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

from .context import PipelineContext
from .executor import PipelineExecutor
from .step import Step


class Pipeline:
    """
    An ordered collection of :class:`~ai_pipeline_builder.step.Step` objects that are
    executed against a shared :class:`~ai_pipeline_builder.context.PipelineContext`.

    Usage::

        pipeline = Pipeline(name="demo")
        pipeline.add_step(step_a)
        pipeline.add_step(step_b)

        result = pipeline.run({"input": "hello"})
        print(pipeline.get_result())

    You can also run pipelines asynchronously::

        result = await pipeline.run_async({"input": "hello"})
    """

    def __init__(
        self,
        name: str = "pipeline",
        executor: Optional[PipelineExecutor] = None,
    ) -> None:
        self.name = name
        self._steps: List[Step] = []
        self._context: Optional[PipelineContext] = None
        self._executor: PipelineExecutor = executor or PipelineExecutor()

    # ------------------------------------------------------------------
    # Step management
    # ------------------------------------------------------------------

    def add_step(self, step: Step) -> "Pipeline":
        """
        Append *step* to the end of the pipeline.

        Args:
            step: A :class:`~ai_pipeline_builder.step.Step` instance.

        Returns:
            *self* so calls can be chained.
        """
        if not isinstance(step, Step):
            raise TypeError(f"Expected a Step instance, got {type(step).__name__}")
        self._steps.append(step)
        return self

    def get_steps(self) -> List[Step]:
        """Return a shallow copy of the ordered step list."""
        return list(self._steps)

    def remove_step(self, name: str) -> bool:
        """
        Remove the first step with the given *name*.

        Returns:
            ``True`` if a step was removed, ``False`` if not found.
        """
        for i, step in enumerate(self._steps):
            if step.name == name:
                del self._steps[i]
                return True
        return False

    # ------------------------------------------------------------------
    # Synchronous execution
    # ------------------------------------------------------------------

    def run(self, initial_context: Optional[Dict[str, Any]] = None) -> PipelineContext:
        """
        Execute all steps sequentially and return the final context.

        Args:
            initial_context: Optional mapping used to seed the context before
                             the first step runs.

        Returns:
            The :class:`~ai_pipeline_builder.context.PipelineContext` after all
            steps have completed.
        """
        self._context = PipelineContext(initial_context or {})
        self._executor.execute(self._steps, self._context)
        return self._context

    # ------------------------------------------------------------------
    # Asynchronous execution
    # ------------------------------------------------------------------

    async def run_async(
        self, initial_context: Optional[Dict[str, Any]] = None
    ) -> PipelineContext:
        """
        Execute all steps asynchronously and return the final context.

        Args:
            initial_context: Optional mapping used to seed the context before
                             the first step runs.

        Returns:
            The :class:`~ai_pipeline_builder.context.PipelineContext` after all
            steps have completed.
        """
        self._context = PipelineContext(initial_context or {})
        await self._executor.execute_async(self._steps, self._context)
        return self._context

    def run_async_blocking(
        self, initial_context: Optional[Dict[str, Any]] = None
    ) -> PipelineContext:
        """Convenience wrapper that runs :meth:`run_async` via ``asyncio.run``."""
        return asyncio.run(self.run_async(initial_context))

    # ------------------------------------------------------------------
    # Result access
    # ------------------------------------------------------------------

    def get_result(self) -> Optional[Dict[str, Any]]:
        """
        Return the final context as a plain dictionary after a run.

        Returns:
            A dict snapshot of the context, or ``None`` if the pipeline has
            not been run yet.
        """
        if self._context is None:
            return None
        return self._context.to_dict()

    def get_context(self) -> Optional[PipelineContext]:
        """Return the live :class:`PipelineContext` object (post-run)."""
        return self._context

    def get_trace(self):
        """Return the execution trace from the last run."""
        return self._executor.get_trace()

    # ------------------------------------------------------------------
    # Visualization
    # ------------------------------------------------------------------

    def visualize(self) -> str:
        """
        Return an ASCII graph of the pipeline and print it to stdout.

        Example output::

            Pipeline: demo
            ══════════════════════════════════
              [1] source      │ fetch_data
              [2] transform   │ clean_text
              [3] llm_call    │ summarize
              [4] sink        │ save_result
            ══════════════════════════════════

        Returns:
            The visualization string.
        """
        width = 50
        lines: List[str] = []
        lines.append(f"Pipeline: {self.name}")
        lines.append("═" * width)

        if not self._steps:
            lines.append("  (no steps)")
        else:
            for i, step in enumerate(self._steps, start=1):
                connector = "  │  " if i < len(self._steps) else "  └─ "
                lines.append(
                    f"  [{i:2d}] {step.step_type:<12s} {connector} {step.name}"
                )
                if i < len(self._steps):
                    lines.append(f"       {'':12s}  ↓")

        lines.append("═" * width)
        output = "\n".join(lines)
        print(output)
        return output

    # ------------------------------------------------------------------
    # Dunder helpers
    # ------------------------------------------------------------------

    def __len__(self) -> int:
        return len(self._steps)

    def __repr__(self) -> str:  # pragma: no cover
        return f"Pipeline(name={self.name!r}, steps={len(self._steps)})"
