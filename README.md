# dynworkflow

`dynworkflow` 是一个 Python 3.12 库，用于编排动态工作流，工作流节点可以调用一个或多个 ACP Agent。

## 安装

使用项目包管理器安装：

```bash
uv sync
```

运行时依赖为 `websockets`，开发依赖包括 `pytest` 和 `mypy`。

## 快速开始

```python
import dynworkflow as d

flow = d.Flow(
    "document-flow",
    agent=d.AgentClient("ws://127.0.0.1:7433/acp?k=a"),
)

@flow.node("summarize")
def summarize() -> d.TaskGenerator:
    result = yield d.Agent("Summarize the documents in docs/test", path="docs/test")
    return d.Result(result)

flow.execute(summarize())
```

使用 `@flow.node(name)` 声明节点。普通节点可以返回 `None`、`Result`、一个或多个下游 `Execute` 任务，或它们的组合（例如 `return d.Result(value), next_node(x=value)`）。`Result` 只记录本节点结果，不会阻止下游调度。生成器节点可以 `yield Agent` 或 `MultiAgent`，接收 Agent 结果后返回节点结果。

`yield Agent(...)` 返回 `AgentReply`：它与原结果兼容（字符串或 `structure_output` 结构化值），同时带 `session_id` 和 `send(prompt)`，可在同一 ACP 会话中继续追加消息。`send` 返回的也是同类型回复，可继续链式调用：

```python
@flow.node("chat")
def chat() -> d.TaskGenerator:
    reply = yield d.Agent("Start the conversation")
    assert reply.session_id
    next_reply = yield reply.send("Continue")
    return d.Result(next_reply)
```

`send` 沿用原 `Agent` 的 `model`、`path`、`structure_output` 与 ACP 配置，并作为节点内一次新调用参与状态上报（`callIndex` 递增）。同一会话不能并发 `send`；`MultiAgent` 结果不支持 `send`。

## 公共 API

- `Flow`：创建并执行工作流。
- `Flow.node(name)`：注册节点函数。
- `Flow.execute(*tasks)`：在当前进程中执行任务，并在所有节点结束后抛出节点异常。
- `Flow.run(*tasks)`：运行工作流，并监听 stdin 中的 JSONL 控制命令。支持 fork 的平台在 fork 子进程中运行，其他平台（如 Windows）在当前进程中运行。
- `Agent`：描述一次 Agent 请求。
- `AgentReply`：`yield Agent` 的返回结果，兼容原结果值，并带 `session_id` / `send(prompt)`。
- `SendAgent`：`AgentReply.send(prompt)` 返回的续接调用对象。
- `MultiAgent`：并发运行多个 Agent 请求。
- `AgentClient`：连接 ACP WebSocket 端点。
- `Result`：保存节点结果；可与下游任务同时返回。

## 执行语义

- 相互独立的节点会并发运行。
- 节点失败后会立即变为 `error` 状态，并在启用上报时立即发送状态。
- 失败节点不会停止兄弟节点。
- 所有节点异常会在最后统一以 `ExceptionGroup` 抛出。
- 节点和 Agent 的终止命令只影响指定目标；工作流关闭会终止整个工作流。

## 缓存与状态上报

缓存默认启用。可以使用 `Flow(..., cache=False)` 关闭缓存。缓存文件位于 `.alkaid0/workflow.db`；设置 `ALKAID0_WORKFLOW_SESSION_ID` 可以隔离不同会话。

`send` 的结果按 prompt hash 缓存。节点重跑时会跳过已完成的 Agent / `send`，从第一个未完成或未执行的 `send` 继续；未完成状态会在执行前记为 pending。若节点正常结束时缓存中仍有未完成的 `send`，会直接报错。

可以通过 `Flow(..., report=True)` 或环境变量 `ALKAID0_WORKFLOW_REPORT=1` 开启 JSONL 状态上报。`Flow.run()` 会自动开启上报。事件包括 `graph`、`node`、`node_result`、`agent`、`agents_start`、`node_code` 和 `node_log`。

## 示例

参见 `example.py`，其中包含使用 `AgentClient`、`Agent`、`MultiAgent`、分支和回退参数的完整工作流示例。

## 测试

运行测试套件：

```bash
python -m pytest -q
```

运行静态编译检查：

```bash
python -m compileall -q src tests
```

## 文档索引

- `docs/SKILL.md`：仅供 AI Agent 读取的使用说明，保持英文。
- `docs/architecture.md`：面向人的实现与生命周期说明。
- `docs/protocol.md`：stdin 控制命令和 JSONL 上报事件说明。
- `docs/test/ai_must_read.md`：示例工作流读取的测试文档。
