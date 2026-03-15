"""
ai_pipeline_builder — A composable AI pipeline builder.

Chain LLM calls, tools, and transformations into reusable, inspectable workflows.

Quick start::

    from ai_pipeline_builder import PipelineBuilder

    pipeline = (
        PipelineBuilder("demo")
        .source(lambda ctx: {"text": "hello world"})
        .transform("upper", lambda ctx: {"text": ctx.get("text").upper()})
        .sink("print", lambda ctx: print(ctx.get("text")))
        .build()
    )

    pipeline.run()
    pipeline.visualize()
"""

from .builder import PipelineBuilder
from .context import PipelineContext
from .executor import PipelineExecutor, TraceEntry
from .pipeline import Pipeline
from .serializer import PipelineSerializer, SerializationError
from .step import Step, StepError

__all__ = [
    # Core
    "Pipeline",
    "Step",
    "PipelineContext",
    # Builder
    "PipelineBuilder",
    # Executor
    "PipelineExecutor",
    "TraceEntry",
    # Serializer
    "PipelineSerializer",
    # Errors
    "StepError",
    "SerializationError",
]

__version__ = "0.1.0"
__author__ = "DarnOsint"
__license__ = "MIT"
