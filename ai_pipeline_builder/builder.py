"""
PipelineBuilder — fluent API for constructing Pipeline instances.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from .context import PipelineContext
from .executor import PipelineExecutor
from .pipeline import Pipeline
from .step import Step


class PipelineBuilder:
    """
    Fluent, declarative builder for :class:`~ai_pipeline_builder.pipeline.Pipeline` objects.

    Every method (except :meth:`build`) returns *self* so calls can be chained::

        pipeline = (
            PipelineBuilder("my-pipeline")
            .source(fetch_data)
            .transform("clean", clean_text)
            .filter("non_empty", lambda ctx: bool(ctx.get("text")))
            .llm_call("summarize", call_openai)
            .sink("save", persist_result)
            .build()
        )

    Step functions receive a :class:`~ai_pipeline_builder.context.PipelineContext`
    as their first argument and must return either a ``dict`` (merged into the
    context) or ``None``.  Filter functions may return a ``bool``; returning
    ``False`` stops execution.
    """

    def __init__(
        self,
        name: str = "pipeline",
        executor: Optional[PipelineExecutor] = None,
    ) -> None:
        self._name = name
        self._steps: List[Step] = []
        self._executor = executor

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _add(
        self,
        name: str,
        func: Callable,
        step_type: str,
        input_map: Optional[Dict[str, str]] = None,
        output_map: Optional[Dict[str, str]] = None,
        retry: int = 0,
        timeout: Optional[float] = None,
    ) -> "PipelineBuilder":
        step = Step(
            name=name,
            func=func,
            step_type=step_type,
            input_map=input_map or {},
            output_map=output_map or {},
            retry=retry,
            timeout=timeout,
        )
        self._steps.append(step)
        return self

    # ------------------------------------------------------------------
    # Builder methods
    # ------------------------------------------------------------------

    def source(
        self,
        func: Callable,
        name: str = "source",
        *,
        output_map: Optional[Dict[str, str]] = None,
        retry: int = 0,
        timeout: Optional[float] = None,
    ) -> "PipelineBuilder":
        """
        Add a **source** step that produces the initial data for the pipeline.

        Args:
            func:       Callable ``(ctx) -> dict | None``.
            name:       Step name (default ``"source"``).
            output_map: Optional output key remapping.
            retry:      Number of retry attempts on failure.
            timeout:    Per-attempt timeout in seconds.
        """
        return self._add(name, func, "source", output_map=output_map, retry=retry, timeout=timeout)

    def transform(
        self,
        name: str,
        func: Callable,
        *,
        input_map: Optional[Dict[str, str]] = None,
        output_map: Optional[Dict[str, str]] = None,
        retry: int = 0,
        timeout: Optional[float] = None,
    ) -> "PipelineBuilder":
        """
        Add a **transform** step that reads from and writes to the context.

        Args:
            name:       Unique step name.
            func:       Callable ``(ctx, **kwargs) -> dict | None``.
            input_map:  Map ``{kwarg_name: context_key}`` for function inputs.
            output_map: Map ``{func_return_key: context_key}`` for outputs.
            retry:      Number of retry attempts on failure.
            timeout:    Per-attempt timeout in seconds.
        """
        return self._add(
            name, func, "transform",
            input_map=input_map, output_map=output_map,
            retry=retry, timeout=timeout,
        )

    def filter(
        self,
        name: str,
        func: Callable,
        *,
        input_map: Optional[Dict[str, str]] = None,
        retry: int = 0,
        timeout: Optional[float] = None,
    ) -> "PipelineBuilder":
        """
        Add a **filter** step that halts the pipeline when *func* returns ``False``.

        Args:
            name:      Unique step name.
            func:      Callable ``(ctx, **kwargs) -> bool``.
            input_map: Map ``{kwarg_name: context_key}`` for function inputs.
            retry:     Number of retry attempts on failure.
            timeout:   Per-attempt timeout in seconds.
        """
        def _filter_wrapper(ctx: PipelineContext, **kwargs) -> Optional[Dict[str, Any]]:
            passed = func(ctx, **kwargs)
            if passed is False or passed is None:
                return False  # type: ignore[return-value]
            return None  # truthy filter — continue pipeline

        return self._add(
            name, _filter_wrapper, "filter",
            input_map=input_map, retry=retry, timeout=timeout,
        )

    def llm_call(
        self,
        name: str,
        func: Callable,
        *,
        input_map: Optional[Dict[str, str]] = None,
        output_map: Optional[Dict[str, str]] = None,
        retry: int = 1,
        timeout: Optional[float] = 60.0,
    ) -> "PipelineBuilder":
        """
        Add an **llm_call** step wrapping an LLM API invocation.

        Defaults to ``retry=1`` and ``timeout=60`` seconds, as LLM calls are
        inherently network-bound and may transiently fail.

        Args:
            name:       Unique step name.
            func:       Callable ``(ctx, **kwargs) -> dict | None``.
            input_map:  Map ``{kwarg_name: context_key}`` for function inputs.
            output_map: Map ``{func_return_key: context_key}`` for outputs.
            retry:      Number of retry attempts on failure (default 1).
            timeout:    Per-attempt timeout in seconds (default 60).
        """
        return self._add(
            name, func, "llm_call",
            input_map=input_map, output_map=output_map,
            retry=retry, timeout=timeout,
        )

    def tool_call(
        self,
        name: str,
        func: Callable,
        *,
        input_map: Optional[Dict[str, str]] = None,
        output_map: Optional[Dict[str, str]] = None,
        retry: int = 0,
        timeout: Optional[float] = 30.0,
    ) -> "PipelineBuilder":
        """
        Add a **tool_call** step wrapping an external tool or API.

        Args:
            name:       Unique step name.
            func:       Callable ``(ctx, **kwargs) -> dict | None``.
            input_map:  Map ``{kwarg_name: context_key}`` for function inputs.
            output_map: Map ``{func_return_key: context_key}`` for outputs.
            retry:      Number of retry attempts on failure.
            timeout:    Per-attempt timeout in seconds (default 30).
        """
        return self._add(
            name, func, "tool_call",
            input_map=input_map, output_map=output_map,
            retry=retry, timeout=timeout,
        )

    def sink(
        self,
        name: str,
        func: Callable,
        *,
        input_map: Optional[Dict[str, str]] = None,
        retry: int = 0,
        timeout: Optional[float] = None,
    ) -> "PipelineBuilder":
        """
        Add a **sink** step that consumes the final result (e.g. save, print, emit).

        Sinks typically return ``None``; any dict they return is still merged
        into the context.

        Args:
            name:      Unique step name.
            func:      Callable ``(ctx, **kwargs) -> None | dict``.
            input_map: Map ``{kwarg_name: context_key}`` for function inputs.
            retry:     Number of retry attempts on failure.
            timeout:   Per-attempt timeout in seconds.
        """
        return self._add(
            name, func, "sink",
            input_map=input_map, retry=retry, timeout=timeout,
        )

    # ------------------------------------------------------------------
    # Build
    # ------------------------------------------------------------------

    def build(self) -> Pipeline:
        """
        Construct and return the configured :class:`~ai_pipeline_builder.pipeline.Pipeline`.

        Returns:
            A ready-to-run :class:`Pipeline` with all steps attached.
        """
        pipeline = Pipeline(name=self._name, executor=self._executor)
        for step in self._steps:
            pipeline.add_step(step)
        return pipeline

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    def steps(self) -> List[Step]:
        """Return the list of steps configured so far (before building)."""
        return list(self._steps)

    def __repr__(self) -> str:  # pragma: no cover
        return f"PipelineBuilder(name={self._name!r}, steps={len(self._steps)})"
