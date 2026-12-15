---
name: dynworkflow
description: Use dynworkflow to define and run dynamic Python workflows with concurrent nodes and ACP agents. Use this skill when creating workflows, adding nodes, invoking Agent or MultiAgent, supplying partial node arguments, configuring caching or reporting, or diagnosing workflow execution behavior.
---

# dynworkflow Usage

## Purpose

Use `dynworkflow` to define and run dynamic workflows composed of multiple nodes. Nodes can execute regular Python logic or call `Agent` and `MultiAgent`.

## Import

```python
import dynworkflow as d
```

When running directly from an uninstalled source checkout, the example may use:

```python
import src.dynworkflow as d
```

## Create a Flow

```python
flow = d.Flow("workflow-id")
```

The positional argument is the workflow ID. Agent connectivity is resolved by the runtime configuration.

## Define Nodes

```python
@flow.node("Node Name")
def node_name(value: int) -> d.NodeResult:
    return d.Result(value)
```

Calling a node function does not execute it immediately. It returns an `Execute` task. You may provide only part of the declared arguments; the node keeps those values until later calls fill the remaining arguments:

```python
@flow.node("Two Values")
def two_values(val1: int, val2: int) -> d.NodeResult:
    return d.Result(val1 + val2)

first = two_values(val1=1)  # val2 is still unfilled
second = two_values(val2=2)  # fills the remaining argument
flow.run(first, second)       # both tasks fill the same node before it runs
```

A node is scheduled only after every declared argument has been filled. If `val1` and `val2` are declared, supplying only `val1` does not run the node or any downstream nodes; a later call must supply `val2` first. Default-valued parameters are considered filled by their defaults.

Supported node return values:

- `None`: finish the node.
- `d.Result(value)`: store this node's result.
- One downstream task: continue with one node.
- A `list` or `tuple` of downstream tasks: continue with multiple nodes.
- Any combination of one `d.Result(value)` and downstream tasks, for example `return d.Result(value), next_node(x=value)`. `Result` only stores the value and does not stop downstream scheduling.
- Returning more than one `d.Result` from a single node is an error.

## Call Agents

Define a node as a generator when it needs an agent:

```python
@flow.node("Summarize")
def summarize() -> d.TaskGenerator:
    result = yield d.Agent(
        "Summarize the documents",
        model="",
        path="docs/test",
    )
    return d.Result(result)
```

The value received from `yield` is an `AgentReply`. It behaves like the original result value (string, or structured value when `structure_output=True`) and additionally exposes `session_id` and `send(prompt)`. Use `MultiAgent` for multiple concurrent agent requests:

```python
@flow.node("Calculate")
def calculate() -> d.TaskGenerator:
    results = yield d.MultiAgent(
        d.Agent("Calculate 1 + 1"),
        d.Agent("Calculate 2 + 2"),
    )
    return d.Result(results)
```

## Continue a Conversation

Call `send(prompt)` on an `AgentReply` to append another user message to the same ACP session. Yielding the returned object produces another `AgentReply`, so sends can be chained:

```python
@flow.node("Chat")
def chat() -> d.TaskGenerator:
    reply = yield d.Agent("Start the conversation")
    assert reply.session_id
    next_reply = yield reply.send("Continue")
    return d.Result(next_reply)
```

- `send` reuses the original `Agent`'s `model`, `path`, `structure_output`, and ACP client configuration, and counts as a new call in the node (its `callIndex` increases).
- Each send opens a fresh connection, resumes the existing session with `session/resume`, and sends a new `session/prompt`.
- The same conversation cannot run concurrent sends; doing so raises an exception.
- `MultiAgent` results do not support `send`.
- Send results are cached by prompt hash. On re-run, completed Agent/send steps are skipped and execution resumes from the first unfinished or not-yet-executed send. A node that finishes while an unfinished send remains in cache raises an error.

## Pass Values Between Nodes

```python
@flow.node("Start")
def start() -> d.NodeResult:
    return next_step(val1=1)

@flow.node("Next")
def next_step(val1: int, val2: int) -> d.NodeResult:
    return d.Result(val1 + val2)

# The downstream node remains pending until both val1 and val2 are filled.
flow.run(start())
```

A node can return multiple downstream tasks:

```python
return first(value=1), second(value=2)
```

Store a result and continue scheduling downstream tasks in the same return value:

```python
@flow.node("Start")
def start() -> d.NodeResult:
    return d.Result("started"), next_step(val1=1)
```

## Run a Workflow

Independent nodes run concurrently. When a node fails, it is immediately marked `error` and reported when reporting is enabled, but sibling nodes continue running. After all nodes finish, collected failures are raised together as an `ExceptionGroup`.

```python
flow.run(start())
```

`run()` executes the workflow in a forked child process on platforms that support `fork`, while the parent listens for JSONL control commands on stdin. On platforms without `fork` (such as Windows) it executes the workflow in the current process instead. Reporting is enabled automatically by `run()`.

## Caching

Persistent caching takes effect only when the relevant workflow, node, function source, session scope, and arguments can be represented in the cache key. A node whose source or arguments cannot be serialized is not cached. The cache is also bypassed when the cache backend is unavailable.

## Clean history value

`clean_cache()` does not clear persistent workflow or agent cache records. It clears the selected node's in-memory output-argument state so that its parameters can be filled again:

```python
node.clean_cache()               # clear all cached output arguments for this node
node.clean_cache("argument_name")  # clear one output argument
```
