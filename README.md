## 💖 Support This Project — Donations Keep It Free!
Built for the developer and AI agent community. If this saved you hours of work, please consider donating:
- **Bitcoin (BTC):** `bc1pzwa89e05x3ym25729tdduc0t77ktpe2xf24mwlw6ryamx3dz6v9q478eul`
- **Solana (SOL):** `DScse4Skd1JpW3sc7RrdMeJdZVkUpXw6X98B28Uv9Gmp`
Every contribution keeps this project free and actively maintained. Thank you! 🙏
---

# ai-pipeline-builder

A composable AI pipeline builder — chain LLM calls, tools, and transformations into reusable workflows.

## Features

- **Composable Steps**: Chain LLM calls, tool invocations, and data transformations into clean, reusable pipelines.
- **Fluent Builder API**: Build pipelines declaratively with `source()`, `transform()`, `filter()`, `llm_call()`, `tool_call()`, and `sink()`.
- **Async & Parallel Execution**: Run steps sequentially or in parallel with full async support.
- **Retry & Timeout**: Per-step retry logic and timeout configuration out of the box.
- **Pipeline Context**: Shared key-value context with snapshots and restore for safe state management.
- **Serialization**: Save and load pipelines as YAML or JSON for versioning and sharing.
- **Execution Tracing**: Full trace of every step for debugging and observability.
- **Visualization**: ASCII graph visualization of pipeline structure.

## Installation

```bash
pip install -r requirements.txt
```

Or install directly:

```bash
pip install pydantic>=2.0 pyyaml
```

## Quick Start

```python
from ai_pipeline_builder import Pipeline, PipelineBuilder

# Fluent builder approach
pipeline = (
    PipelineBuilder("my-pipeline")
    .source(lambda ctx: {"raw": "Hello, World!"})
    .transform("upper", lambda ctx: {"text": ctx.get("raw").upper()})
    .filter("non_empty", lambda ctx: bool(ctx.get("text")))
    .sink("print_result", lambda ctx: print(ctx.get("text")))
    .build()
)

result = pipeline.run()
print(pipeline.get_result())
```

## Pipeline API

### `Pipeline`

| Method | Description |
|---|---|
| `add_step(step)` | Add a `Step` instance to the pipeline |
| `run(initial_context)` | Execute the pipeline synchronously |
| `run_async(initial_context)` | Execute the pipeline asynchronously |
| `get_result()` | Return the final context after execution |
| `visualize()` | Print an ASCII graph of the pipeline |

### `PipelineBuilder`

| Method | Description |
|---|---|
| `source(func)` | Add a data source step |
| `transform(name, func)` | Add a transformation step |
| `filter(name, func)` | Add a boolean filter step (stops pipeline on False) |
| `llm_call(name, func)` | Add an LLM call step |
| `tool_call(name, func)` | Add a tool invocation step |
| `sink(name, func)` | Add a terminal sink step |
| `build()` | Return the constructed `Pipeline` |

### `Step`

```python
Step(
    name="my_step",
    func=my_function,
    input_map={"arg_key": "context_key"},   # map context keys to func args
    output_map={"result_key": "func_output_key"},  # map func output to context
    retry=3,       # number of retries on failure
    timeout=30.0,  # timeout in seconds
)
```

### `PipelineContext`

| Method | Description |
|---|---|
| `get(key)` | Retrieve a value by key |
| `set(key, value)` | Set a value |
| `merge(dict)` | Merge a dictionary into the context |
| `snapshot()` | Return an immutable snapshot of current state |
| `restore(snapshot)` | Restore context from a snapshot |

### `PipelineSerializer`

```python
from ai_pipeline_builder import PipelineSerializer

yaml_str = PipelineSerializer.to_yaml(pipeline)
pipeline  = PipelineSerializer.from_yaml(yaml_str)

json_str  = PipelineSerializer.to_json(pipeline)
pipeline  = PipelineSerializer.from_json(json_str)
```

### `PipelineExecutor`

```python
from ai_pipeline_builder import PipelineExecutor

executor = PipelineExecutor(pipeline)
executor.execute(context)
executor.execute_parallel(steps, context)  # run steps concurrently
trace = executor.get_trace()               # full execution trace
```

## Examples

```bash
python examples/basic_pipeline.py
python examples/llm_pipeline.py
```

## Project Structure

```
ai-pipeline-builder/
├── ai_pipeline_builder/
│   ├── __init__.py
│   ├── pipeline.py       # Pipeline orchestrator
│   ├── step.py           # Step definition
│   ├── builder.py        # Fluent PipelineBuilder
│   ├── executor.py       # PipelineExecutor (sync + async + parallel)
│   ├── context.py        # PipelineContext (shared state)
│   └── serializer.py     # YAML / JSON serialization
├── examples/
│   ├── basic_pipeline.py
│   └── llm_pipeline.py
├── requirements.txt
├── LICENSE
└── README.md
```

## License

MIT License — see [LICENSE](LICENSE) for details.
