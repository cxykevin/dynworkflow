import threading
from typing import Any

import pytest

from src.dynworkflow import Agent, Flow, Result
from src.dynworkflow.agent import AgentReply, AgentStatusEnum


class ChainACP:
    """支持 session/resume 的假 ACP，用于测试链式 send。"""

    def __init__(self, fail_on: str | None = None) -> None:
        self.fail_on = fail_on
        self.new_calls: list[str] = []
        self.calls: list[tuple[str, str]] = []
        self.session_counter = 0

    def run(self, prompt: str, *, model: str = "", cwd: Any = ".",
            status: Any = None) -> str:
        self.new_calls.append(prompt)
        self.session_counter += 1
        session_id = f"sess-{self.session_counter}"
        if status is not None:
            status.session_id = session_id
        return f"out:{prompt}"

    def run_resumed(self, prompt: str, session_id: str, *, model: str = "",
                    cwd: Any = ".", status: Any = None) -> str:
        if self.fail_on == prompt:
            self.fail_on = None
            if status is not None:
                status.session_id = session_id
            raise RuntimeError("interrupted send")
        self.calls.append((prompt, session_id))
        if status is not None:
            status.session_id = session_id
        return f"reply:{prompt}"


def _build_chain(acp: Any, prompts: tuple[str, str, str]) -> tuple[Flow, Any]:
    flow = Flow("wf-send", agent=acp)

    @flow.node("chain")
    def chain(marker: object) -> Any:
        first = yield Agent(prompts[0])
        assert first.session_id == "sess-1"
        second = yield first.send(prompts[1])
        assert isinstance(second, AgentReply)
        assert second.session_id == "sess-1"
        third = yield second.send(prompts[2])
        return Result(third)

    return flow, chain


def test_agent_yield_reply_supports_send_chain_and_cache_replay(
        tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    acp = ChainACP()
    token = object()
    flow, chain = _build_chain(acp, ("p0", "p1", "p2"))

    flow.execute(chain(marker=token))
    assert flow._result["chain"] == "reply:p2"
    assert acp.new_calls == ["p0"]
    assert acp.calls == [("p1", "sess-1"), ("p2", "sess-1")]
    assert [len(group) for group in chain.agents] == [1, 1, 1]
    assert [group[0].call_index for group in chain.agents] == [1, 2, 3]
    assert [group[0].prompt for group in chain.agents] == ["p0", "p1", "p2"]
    assert all(group[0].status is AgentStatusEnum.SUCCESS
               for group in chain.agents)

    # 新 Flow 重跑：Agent 与两次 send 全部命中缓存，且需恢复 session id
    flow2, chain2 = _build_chain(acp, ("p0", "p1", "p2"))
    flow2.execute(chain2(marker=token))
    assert flow2._result["chain"] == "reply:p2"
    assert acp.new_calls == ["p0"]
    assert acp.calls == [("p1", "sess-1"), ("p2", "sess-1")]


def test_interrupted_send_resumes_from_pending_entry(
        tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    acp = ChainACP(fail_on="p1")
    token = object()
    flow, chain = _build_chain(acp, ("p0", "p1", "p2"))

    with pytest.raises(ExceptionGroup):
        flow.execute(chain(marker=token))
    assert acp.new_calls == ["p0"]
    assert acp.calls == []

    # 新 Flow 重跑：跳过已缓存的 Agent，从 pending 的 p1 继续，再执行 p2
    flow2, chain2 = _build_chain(acp, ("p0", "p1", "p2"))
    flow2.execute(chain2(marker=token))
    assert acp.new_calls == ["p0"]
    assert acp.calls == [("p1", "sess-1"), ("p2", "sess-1")]
    assert flow2._result["chain"] == "reply:p2"


def test_node_ending_with_pending_send_raises(
        tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    acp = ChainACP(fail_on="p1")
    token = object()
    flow, chain = _build_chain(acp, ("p0", "p1", "p2"))
    with pytest.raises(ExceptionGroup):
        flow.execute(chain(marker=token))

    # 新节点（同 node_id / workflow）不再走到遗留的 send，节点结束时应报错
    flow2 = Flow("wf-send", agent=acp)

    @flow2.node("chain")
    def chain(marker: object) -> Any:
        first = yield Agent("p0")
        return Result(first)

    with pytest.raises(ExceptionGroup) as exc_info:
        flow2.execute(chain(marker=token))
    assert any("unfinished send" in str(error)
               for error in exc_info.value.exceptions)


def test_concurrent_send_raises(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    started = threading.Event()
    release = threading.Event()

    class BlockingACP:
        def run_resumed(self, prompt: str, session_id: str, *,
                        model: str = "", cwd: Any = ".",
                        status: Any = None) -> str:
            started.set()
            release.wait(2)
            return "done"

    agent = Agent("p0")
    reply = AgentReply("first", "sess", agent=agent)
    acp = BlockingACP()
    first_send = reply.send("a")
    second_send = reply.send("b")
    errors: list[BaseException] = []

    def run_first() -> None:
        try:
            first_send.run([], acp, cache_ctx=None)
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=run_first)
    thread.start()
    try:
        assert started.wait(2)
        with pytest.raises(RuntimeError, match="Concurrent send"):
            second_send.run([], acp, cache_ctx=None)
    finally:
        release.set()
        thread.join(2)
    assert errors == []


def test_send_inherits_structure_output(
        tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)

    class StructuredACP:
        def run(self, prompt: str, *, model: str = "", cwd: Any = ".",
                status: Any = None) -> str:
            if status is not None:
                status.session_id = "struct-session"
            return '{"ok": true}'

        def run_resumed(self, prompt: str, session_id: str, *,
                        model: str = "", cwd: Any = ".",
                        status: Any = None) -> str:
            if status is not None:
                status.session_id = session_id
            return '{"next": 2}'

    flow = Flow("wf-struct", agent=StructuredACP())

    @flow.node("structured")
    def structured(marker: object) -> Any:
        first = yield Agent("p0", structure_output=True)
        assert first == {"ok": True}
        assert first["ok"] is True
        second = yield first.send("p1")
        assert second == {"next": 2}
        assert second.get("next") == 2
        return Result(second)

    flow.execute(structured(marker=object()))
    assert flow._result["structured"] == {"next": 2}
