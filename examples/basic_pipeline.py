"""
examples/basic_pipeline.py
--------------------------
Demonstrates the core features of ai-pipeline-builder:
  - PipelineBuilder fluent API
  - source / transform / filter / sink steps
  - PipelineContext (get / set / snapshot / restore)
  - PipelineSerializer (YAML + JSON round-trip)
  - Execution trace
  - Pipeline visualization

Run:
    python examples/basic_pipeline.py
"""

from __future__ import annotations

import sys
import os

# Allow running from the repo root without installing the package.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ai_pipeline_builder import (
    Pipeline,
    PipelineBuilder,
    PipelineContext,
    PipelineSerializer,
    Step,
)


# ---------------------------------------------------------------------------
# Step functions
# ---------------------------------------------------------------------------

def fetch_words(ctx: PipelineContext) -> dict:
    """Source: inject a list of words into the context."""
    return {"words": ["apple", "banana", "", "cherry", "date", "", "elderberry"]}


def remove_empty(ctx: PipelineContext) -> dict:
    """Transform: strip empty strings from the word list."""
    words = ctx.get("words", [])
    return {"words": [w for w in words if w]}


def capitalize_words(ctx: PipelineContext) -> dict:
    """Transform: capitalize each word."""
    words = ctx.get("words", [])
    return {"words": [w.capitalize() for w in words], "count": len(words)}


def join_words(ctx: PipelineContext) -> dict:
    """Transform: join words into a single sentence."""
    words = ctx.get("words", [])
    sentence = ", ".join(words) + "."
    return {"sentence": sentence}


def has_words(ctx: PipelineContext) -> bool:
    """Filter: only continue if there are words in the context."""
    return bool(ctx.get("words"))


def print_result(ctx: PipelineContext) -> None:
    """Sink: display the final sentence."""
    print("=" * 50)
    print(f"Word count : {ctx.get('count')}")
    print(f"Sentence   : {ctx.get('sentence')}")
    print("=" * 50)


# ---------------------------------------------------------------------------
# Build the pipeline
# ---------------------------------------------------------------------------

pipeline = (
    PipelineBuilder("word-processor")
    .source(fetch_words, name="fetch_words")
    .filter("has_words", has_words)
    .transform("remove_empty", remove_empty)
    .transform("capitalize", capitalize_words)
    .transform("join", join_words)
    .sink("print_result", print_result)
    .build()
)


# ---------------------------------------------------------------------------
# Visualize structure
# ---------------------------------------------------------------------------

print("\n--- Pipeline Structure ---")
pipeline.visualize()


# ---------------------------------------------------------------------------
# Run the pipeline
# ---------------------------------------------------------------------------

print("\n--- Running pipeline ---")
context = pipeline.run()


# ---------------------------------------------------------------------------
# Inspect the result
# ---------------------------------------------------------------------------

print("\n--- Final context snapshot ---")
result = pipeline.get_result()
for key, value in result.items():
    print(f"  {key}: {value!r}")


# ---------------------------------------------------------------------------
# Execution trace
# ---------------------------------------------------------------------------

print("\n--- Execution trace ---")
for entry in pipeline.get_trace():
    print(f"  [{entry.status:7s}] {entry.step_type:<12s} {entry.name:<20s}  {entry.duration_s*1000:.2f} ms")


# ---------------------------------------------------------------------------
# Context snapshot / restore demo
# ---------------------------------------------------------------------------

print("\n--- Snapshot / restore demo ---")
ctx = PipelineContext({"x": 1, "y": 2})
snap = ctx.snapshot()
ctx.set("x", 999)
print(f"  After mutation  : x={ctx.get('x')}")
ctx.restore(snap)
print(f"  After restore   : x={ctx.get('x')}")


# ---------------------------------------------------------------------------
# Serialization round-trip
# ---------------------------------------------------------------------------

print("\n--- Serialization round-trip ---")

# Register callables by name so the deserializer can resolve them.
for func in [fetch_words, remove_empty, capitalize_words, join_words, has_words, print_result]:
    PipelineSerializer.register(func.__name__, func)

yaml_str = PipelineSerializer.to_yaml(pipeline)
print("YAML (first 300 chars):")
print(yaml_str[:300])

pipeline2 = PipelineSerializer.from_yaml(yaml_str)
print(f"\nDeserialized pipeline has {len(pipeline2)} steps — OK")

json_str = PipelineSerializer.to_json(pipeline)
pipeline3 = PipelineSerializer.from_json(json_str)
print(f"JSON round-trip pipeline has {len(pipeline3)} steps — OK")
