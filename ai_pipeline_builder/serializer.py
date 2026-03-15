"""
PipelineSerializer — save and load pipeline definitions as YAML or JSON.

Because pipeline steps contain Python callables (which are not serializable),
the serializer operates on *pipeline metadata* (name, step names, step types,
retry, timeout, input_map, output_map).  The callable registry pattern lets
you round-trip a pipeline definition if you register callables by name before
deserializing.

Usage::

    from ai_pipeline_builder import PipelineSerializer

    # Register callables so they can be resolved by name
    PipelineSerializer.register("fetch_data", fetch_data)
    PipelineSerializer.register("clean_text", clean_text)

    yaml_str  = PipelineSerializer.to_yaml(pipeline)
    pipeline2 = PipelineSerializer.from_yaml(yaml_str)

    json_str  = PipelineSerializer.to_json(pipeline)
    pipeline3 = PipelineSerializer.from_json(json_str)
"""

from __future__ import annotations

import json
from typing import Any, Callable, Dict, Optional

import yaml  # pyyaml

from .pipeline import Pipeline
from .step import Step


class SerializationError(Exception):
    """Raised when a pipeline cannot be serialized or deserialized."""


class PipelineSerializer:
    """
    Converts :class:`~ai_pipeline_builder.pipeline.Pipeline` instances to and
    from YAML and JSON representations.

    Callable registry
    -----------------
    Steps contain Python callables, which cannot be serialized directly.
    Use :meth:`register` to map string names to callables.  When a pipeline
    is serialized the callable's ``__name__`` attribute is stored; when
    deserialized the registry is consulted to retrieve the callable.

    If a callable cannot be resolved during deserialization a
    :class:`SerializationError` is raised.
    """

    _registry: Dict[str, Callable] = {}

    # ------------------------------------------------------------------
    # Registry
    # ------------------------------------------------------------------

    @classmethod
    def register(cls, name: str, func: Callable) -> None:
        """
        Register *func* under *name* so it can be resolved during deserialization.

        Args:
            name: The string identifier used in the serialized form.
            func: The callable to associate with *name*.
        """
        cls._registry[name] = func

    @classmethod
    def unregister(cls, name: str) -> None:
        """Remove *name* from the registry (no-op if absent)."""
        cls._registry.pop(name, None)

    @classmethod
    def clear_registry(cls) -> None:
        """Remove all registered callables."""
        cls._registry.clear()

    # ------------------------------------------------------------------
    # Internal serialization helpers
    # ------------------------------------------------------------------

    @classmethod
    def _pipeline_to_dict(cls, pipeline: Pipeline) -> Dict[str, Any]:
        """Convert a Pipeline to a plain dict."""
        steps = []
        for step in pipeline.get_steps():
            func_name = getattr(step.func, "__name__", repr(step.func))
            steps.append(
                {
                    "name": step.name,
                    "func": func_name,
                    "step_type": step.step_type,
                    "input_map": step.input_map,
                    "output_map": step.output_map,
                    "retry": step.retry,
                    "timeout": step.timeout,
                }
            )
        return {"pipeline_name": pipeline.name, "steps": steps}

    @classmethod
    def _dict_to_pipeline(cls, data: Dict[str, Any]) -> Pipeline:
        """Reconstruct a Pipeline from a plain dict."""
        pipeline = Pipeline(name=data.get("pipeline_name", "pipeline"))
        for s in data.get("steps", []):
            func_name = s["func"]
            if func_name not in cls._registry:
                raise SerializationError(
                    f"Callable '{func_name}' is not registered. "
                    f"Call PipelineSerializer.register('{func_name}', <func>) before deserializing."
                )
            step = Step(
                name=s["name"],
                func=cls._registry[func_name],
                step_type=s.get("step_type", "generic"),
                input_map=s.get("input_map", {}),
                output_map=s.get("output_map", {}),
                retry=s.get("retry", 0),
                timeout=s.get("timeout"),
            )
            pipeline.add_step(step)
        return pipeline

    # ------------------------------------------------------------------
    # YAML
    # ------------------------------------------------------------------

    @classmethod
    def to_yaml(cls, pipeline: Pipeline) -> str:
        """
        Serialize *pipeline* to a YAML string.

        Args:
            pipeline: The pipeline to serialize.

        Returns:
            A YAML-encoded string representing the pipeline definition.
        """
        data = cls._pipeline_to_dict(pipeline)
        return yaml.dump(data, sort_keys=False, allow_unicode=True)

    @classmethod
    def from_yaml(cls, yaml_str: str) -> Pipeline:
        """
        Deserialize a pipeline from a YAML string.

        Args:
            yaml_str: YAML string previously produced by :meth:`to_yaml`.

        Returns:
            A reconstructed :class:`~ai_pipeline_builder.pipeline.Pipeline`.

        Raises:
            SerializationError: If a callable name cannot be resolved.
        """
        data = yaml.safe_load(yaml_str)
        return cls._dict_to_pipeline(data)

    @classmethod
    def to_yaml_file(cls, pipeline: Pipeline, path: str) -> None:
        """Write the YAML representation of *pipeline* to *path*."""
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(cls.to_yaml(pipeline))

    @classmethod
    def from_yaml_file(cls, path: str) -> Pipeline:
        """Load a pipeline from a YAML file at *path*."""
        with open(path, encoding="utf-8") as fh:
            return cls.from_yaml(fh.read())

    # ------------------------------------------------------------------
    # JSON
    # ------------------------------------------------------------------

    @classmethod
    def to_json(cls, pipeline: Pipeline, indent: int = 2) -> str:
        """
        Serialize *pipeline* to a JSON string.

        Args:
            pipeline: The pipeline to serialize.
            indent:   JSON indentation level (default 2).

        Returns:
            A JSON-encoded string representing the pipeline definition.
        """
        data = cls._pipeline_to_dict(pipeline)
        return json.dumps(data, indent=indent, ensure_ascii=False)

    @classmethod
    def from_json(cls, json_str: str) -> Pipeline:
        """
        Deserialize a pipeline from a JSON string.

        Args:
            json_str: JSON string previously produced by :meth:`to_json`.

        Returns:
            A reconstructed :class:`~ai_pipeline_builder.pipeline.Pipeline`.

        Raises:
            SerializationError: If a callable name cannot be resolved.
        """
        data = json.loads(json_str)
        return cls._dict_to_pipeline(data)

    @classmethod
    def to_json_file(cls, pipeline: Pipeline, path: str, indent: int = 2) -> None:
        """Write the JSON representation of *pipeline* to *path*."""
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(cls.to_json(pipeline, indent=indent))

    @classmethod
    def from_json_file(cls, path: str) -> Pipeline:
        """Load a pipeline from a JSON file at *path*."""
        with open(path, encoding="utf-8") as fh:
            return cls.from_json(fh.read())
