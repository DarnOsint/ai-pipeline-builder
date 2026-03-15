"""
examples/llm_pipeline.py
------------------------
Demonstrates an AI-augmented pipeline using ai-pipeline-builder:
  - llm_call steps (mocked so the example runs without API keys)
  - tool_call steps
  - Parallel step execution
  - Retry / timeout configuration
  - Async execution via run_async

To use a real LLM, replace the mock functions with calls to your
preferred SDK (openai, anthropic, cohere, etc.).

Run:
    python examples/llm_pipeline.py
"""

from __future__ import annotations

import asyncio
import sys
import os
import time

# Allow running from the repo root without installing the package.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ai_pipeline_builder import (
    PipelineBuilder,
    PipelineContext,
    PipelineExecutor,
    PipelineSerializer,
)


# ---------------------------------------------------------------------------
# Mock LLM and tool functions
# (swap these for real API calls in production)
# ---------------------------------------------------------------------------

def load_document(ctx: PipelineContext) -> dict:
    """Source: load a raw document for processing."""
    document = (
        "Artificial intelligence (AI) is transforming every industry. "
        "From healthcare to finance, machine learning models are automating "
        "decisions that previously required human expertise. "
        "However, challenges around safety, bias, and interpretability remain."
    )
    return {"document": document, "doc_length": len(document)}


def preprocess_text(ctx: PipelineContext) -> dict:
    """Transform: clean and normalise the document text."""
    text = ctx.get("document", "")
    cleaned = " ".join(text.split())          # collapse whitespace
    cleaned = cleaned.replace("\u2018", "'").replace("\u2019", "'")  # smart quotes
    return {"cleaned_text": cleaned}


def mock_llm_summarize(ctx: PipelineContext) -> dict:
    """
    LLM call: summarise the document.

    In production replace this body with something like:
        import openai
        response = openai.chat.completions.create(
            model="gpt-4o-mini",
            messages=[{"role": "user", "content": f"Summarize: {ctx.get('cleaned_text')}"}],
        )
        return {"summary": response.choices[0].message.content}
    """
    text = ctx.get("cleaned_text", "")
    # Simulate latency
    time.sleep(0.05)
    sentences = text.split(". ")
    summary = sentences[0] + "." if sentences else text
    return {"summary": summary, "llm_model": "gpt-4o-mini (mock)"}


def mock_llm_extract_topics(ctx: PipelineContext) -> dict:
    """LLM call: extract key topics from the document."""
    time.sleep(0.03)
    return {
        "topics": ["artificial intelligence", "machine learning", "safety", "bias"],
        "topic_count": 4,
    }


def mock_tool_sentiment(ctx: PipelineContext) -> dict:
    """Tool call: run sentiment analysis (mock)."""
    text = ctx.get("cleaned_text", "")
    # Naive heuristic sentiment
    positive_words = {"transforming", "automating", "expertise"}
    negative_words = {"challenges", "bias"}
    words = set(text.lower().split())
    pos = len(words & positive_words)
    neg = len(words & negative_words)
    sentiment = "positive" if pos > neg else "mixed" if pos == neg else "negative"
    return {"sentiment": sentiment, "sentiment_scores": {"positive": pos, "negative": neg}}


def mock_tool_language_detect(ctx: PipelineContext) -> dict:
    """Tool call: detect document language (mock)."""
    return {"language": "en", "language_confidence": 0.99}


def is_long_enough(ctx: PipelineContext) -> bool:
    """Filter: only continue for documents longer than 50 characters."""
    return ctx.get("doc_length", 0) > 50


def format_report(ctx: PipelineContext) -> dict:
    """Transform: assemble a final structured report."""
    report = {
        "summary": ctx.get("summary"),
        "topics": ctx.get("topics", []),
        "sentiment": ctx.get("sentiment"),
        "language": ctx.get("language"),
        "llm_model": ctx.get("llm_model"),
    }
    return {"report": report}


def print_report(ctx: PipelineContext) -> None:
    """Sink: pretty-print the final report."""
    report = ctx.get("report", {})
    print("\n" + "=" * 60)
    print("  AI ANALYSIS REPORT")
    print("=" * 60)
    print(f"  Language  : {report.get('language', 'unknown').upper()}  "
          f"(model: {report.get('llm_model', 'n/a')})")
    print(f"  Sentiment : {report.get('sentiment', 'unknown')}")
    print(f"  Topics    : {', '.join(report.get('topics', []))}")
    print(f"  Summary   : {report.get('summary', '')}")
    print("=" * 60)


# ---------------------------------------------------------------------------
# 1. Sequential pipeline
# ---------------------------------------------------------------------------

print("\n=== Sequential LLM Pipeline ===")

sequential_pipeline = (
    PipelineBuilder("ai-analysis-sequential")
    .source(load_document, name="load_document")
    .filter("length_check", is_long_enough)
    .transform("preprocess", preprocess_text)
    .llm_call("summarize", mock_llm_summarize, retry=1, timeout=30.0)
    .llm_call("extract_topics", mock_llm_extract_topics, retry=1, timeout=30.0)
    .tool_call("sentiment", mock_tool_sentiment, timeout=10.0)
    .tool_call("lang_detect", mock_tool_language_detect, timeout=5.0)
    .transform("format_report", format_report)
    .sink("print_report", print_report)
    .build()
)

sequential_pipeline.visualize()
sequential_pipeline.run()

print("\n--- Sequential trace ---")
for entry in sequential_pipeline.get_trace():
    print(f"  [{entry.status:7s}] {entry.step_type:<12s} {entry.name:<25s}  {entry.duration_s*1000:.2f} ms")


# ---------------------------------------------------------------------------
# 2. Async pipeline
# ---------------------------------------------------------------------------

print("\n\n=== Async LLM Pipeline ===")

async def run_async_pipeline():
    async_pipeline = (
        PipelineBuilder("ai-analysis-async")
        .source(load_document, name="load_document")
        .transform("preprocess", preprocess_text)
        .llm_call("summarize", mock_llm_summarize, retry=1, timeout=30.0)
        .llm_call("extract_topics", mock_llm_extract_topics, retry=1)
        .tool_call("sentiment", mock_tool_sentiment)
        .tool_call("lang_detect", mock_tool_language_detect)
        .transform("format_report", format_report)
        .sink("print_report", print_report)
        .build()
    )

    ctx = await async_pipeline.run_async()
    print(f"\nAsync run complete — context has {len(list(ctx.keys()))} keys")
    return async_pipeline

async_pipeline = asyncio.run(run_async_pipeline())

print("\n--- Async trace ---")
for entry in async_pipeline.get_trace():
    print(f"  [{entry.status:7s}] {entry.step_type:<12s} {entry.name:<25s}  {entry.duration_s*1000:.2f} ms")


# ---------------------------------------------------------------------------
# 3. Parallel step execution demo
# ---------------------------------------------------------------------------

print("\n\n=== Parallel Tool Execution ===")

async def run_parallel_demo():
    from ai_pipeline_builder import Step

    executor = PipelineExecutor()
    ctx = PipelineContext({"cleaned_text": "AI is transforming industries.", "doc_length": 100})

    parallel_steps = [
        Step(name="sentiment", func=mock_tool_sentiment, step_type="tool_call"),
        Step(name="lang_detect", func=mock_tool_language_detect, step_type="tool_call"),
        Step(name="extract_topics", func=mock_llm_extract_topics, step_type="llm_call"),
    ]

    t0 = time.perf_counter()
    await executor.execute_parallel(parallel_steps, ctx)
    elapsed = time.perf_counter() - t0

    print(f"Parallel execution of {len(parallel_steps)} steps in {elapsed*1000:.1f} ms")
    print(f"  sentiment : {ctx.get('sentiment')}")
    print(f"  language  : {ctx.get('language')}")
    print(f"  topics    : {ctx.get('topics')}")
    executor.print_trace()

asyncio.run(run_parallel_demo())


# ---------------------------------------------------------------------------
# 4. Serialization demo
# ---------------------------------------------------------------------------

print("\n=== Serialization Demo ===")

for func in [
    load_document, preprocess_text, mock_llm_summarize, mock_llm_extract_topics,
    mock_tool_sentiment, mock_tool_language_detect, format_report,
    print_report, is_long_enough,
]:
    PipelineSerializer.register(func.__name__, func)

yaml_str = PipelineSerializer.to_yaml(sequential_pipeline)
print("Pipeline serialized to YAML successfully.")

reloaded = PipelineSerializer.from_yaml(yaml_str)
print(f"Deserialized pipeline: '{reloaded.name}' with {len(reloaded)} steps")

print("\nRunning deserialized pipeline:")
reloaded.run()
