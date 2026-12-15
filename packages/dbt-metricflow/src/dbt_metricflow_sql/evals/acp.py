"""The ACP connection evals run agents over, whichever harness answers: newline-delimited JSON-RPC
over a harness's stdio, as dbt v2 speaks it to dbt Wizard (dbt v2's `wizard.rs`).

Trials share one server for each way a harness is started, each trial in a session of its own. A
harness (`Harness`) says how its server starts, and how a trial's session goes on it: what it asks
for, and how it reads what the server reports. What every harness shares is here: the servers and
their conversations, declining every approval a server asks for, and what a trial's run is.
"""

from __future__ import annotations

import contextlib
import json
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Hashable, Mapping
from dataclasses import dataclass, field, replace
from enum import Enum
from pathlib import Path
from typing import IO, Protocol, Union, cast

from dbt_metricflow_sql.evals.duration import format_duration
from dbt_metricflow_sql.evals.spec import Agent, Case

ACP_VERSION = 1
# How long a server has to stop once dbt is done with it, in seconds, before dbt kills it.
SHUTDOWN_GRACE = 3.0
# How much of a server's stderr an error keeps.
_STDERR_TAIL = 2000
# How many bytes of a server's stderr dbt keeps, enough for `_STDERR_TAIL` characters: a server
# that runs many sessions can write far more.
_STDERR_KEPT = 4 * _STDERR_TAIL

# What a server says: JSON.
Json = Union[dict[str, "Json"], list["Json"], str, int, float, bool, None]


@dataclass(frozen=True)
class Answered:
    """The agent answered."""


@dataclass(frozen=True)
class AgentError:
    """The agent didn't answer properly: its own failure, graded as a failed trial."""

    reason: str


@dataclass(frozen=True)
class InfraError:
    """The trial couldn't happen (the harness missing or failing, no credentials): it isn't graded."""

    reason: str


RunEnd = Union[Answered, AgentError, InfraError]


@dataclass(frozen=True)
class Usage:
    """Tokens across every model call in a trial."""

    input_tokens: int = 0
    # Of `input_tokens`, those read from a cache.
    cached_input_tokens: int = 0
    output_tokens: int = 0
    reasoning_output_tokens: int = 0

    @property
    def total(self) -> int:
        """Input plus output, as `max_tokens` counts them."""
        return self.input_tokens + self.output_tokens


@dataclass(frozen=True)
class ToolCall:
    """A tool the agent called during a trial, redacted."""

    name: str
    arguments: Json
    # What the tool returned, if the harness reports it.
    output: str | None


@dataclass(frozen=True)
class AgentRun:
    """One trial's run of an agent."""

    end: RunEnd
    answer: str | None = None
    # The query the agent says supports its answer.
    sql: str | None = None
    usage: Usage = field(default_factory=Usage)
    tool_calls: list[ToolCall] = field(default_factory=list)
    # The trial's session (Wizard's thread). Without one, `tool_calls` aren't known: a session's
    # updates report them.
    thread_id: str | None = None
    # In seconds.
    duration: float = 0.0
    # Whether `sql` is semantic SQL, compiled to the warehouse's before it's graded.
    semantic: bool = False


class Harness(Protocol):
    """What answers an agent's trials: an ACP server, and how a trial's session goes on it."""

    @property
    def name(self) -> str:
        """As errors name it, e.g. `dbt-wizard`."""
        ...

    def launch(self, agent: Agent) -> Hashable:
        """What `agent`'s server is started with: agents with the same launch share a server."""
        ...

    def spawn(self, launch: Hashable, project_dir: Path) -> Server:
        """Starts a server, as `launch` says, in `project_dir`."""
        ...

    def converse(
        self,
        server: Server,
        agent: Agent,
        question: str,
        project_dir: Path,
        deadline: float,
        on_thread: Callable[[], None] | None,
    ) -> AgentRun:
        """
        Has `agent` answer `question` on `server`, by `deadline`, in a session of its own, calling
        `on_thread` as soon as the session starts, before it has seen the question.
        """
        ...


class Servers:
    """
    The servers an invocation's trials share: one for each harness and launch its agents need.
    Each starts when a trial first needs it; `close` stops them all.
    """

    def __init__(self, harnesses: Mapping[str, Harness], project_dir: Path) -> None:
        # By agent type.
        self._harnesses = harnesses
        self._project_dir = project_dir
        self._lock = threading.Lock()
        # The server each harness and launch's new trials use.
        self._running: dict[tuple[str, Hashable], Server] = {}
        # Every server not yet stopped, retired ones included, and how many trials are on it.
        self._users: dict[Server, int] = {}
        # Whether the run was stopped, as with Ctrl-C: no server starts again.
        self._closed = False

    def __enter__(self) -> Servers:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def run(
        self, agent: Agent, question: str, on_thread: Callable[[], None] | None = None
    ) -> AgentRun:
        """
        Runs `agent` once on `question`, calling `on_thread` as soon as its harness starts the
        trial's session, before it has seen the question.
        """
        started = time.monotonic()
        deadline = started + agent.timeout
        harness = self._harnesses[agent.type]
        key = (agent.type, harness.launch(agent))
        try:
            server = self._server(harness, key)
        except OSError as error:
            run = AgentRun(InfraError(f"couldn't run {harness.name}: {error}"))
        else:
            if server is None:
                return AgentRun(InfraError("the evals were stopped"))
            try:
                run = harness.converse(
                    server, agent, question, self._project_dir, deadline, on_thread
                )
                server.end(run)
            finally:
                self._release(key, server)
        run = replace(run, duration=time.monotonic() - started)
        if (
            isinstance(run.end, Answered)
            and agent.max_tokens is not None
            and run.usage.total > agent.max_tokens
        ):
            run = replace(
                run,
                end=AgentError(
                    f"used {run.usage.total} tokens, over the agent's max_tokens of"
                    f" {agent.max_tokens}"
                ),
            )
        return run

    def close(self) -> None:
        """Stops every server, ending the sessions still on them, and starts no other."""
        with self._lock:
            self._closed = True
            servers, self._users = self._users, {}
            self._running.clear()
        for server in servers:
            server.close()

    def _server(self, harness: Harness, key: tuple[str, Hashable]) -> Server | None:
        """
        The server `key` describes: the running one, or a new one if it isn't or was retired.
        None once the run was stopped.
        """
        with self._lock:
            if self._closed:
                return None
            server = self._running.get(key)
            if server is not None and server.takes_trials():
                self._users[server] += 1
                return server
            # Under the lock, so trials that find the server gone at once start only one.
            new = harness.spawn(key[1], self._project_dir)
            self._running[key] = new
            self._users[new] = 1
            replaced = server if server is not None and self._users.get(server) == 0 else None
            if replaced is not None:
                del self._users[replaced]
        if replaced is not None:
            replaced.close()
        return new

    def _release(self, key: tuple[str, Hashable], server: Server) -> None:
        """
        A trial is done with `server`. A server replaced, as one retired or exited is, stops once
        the trials still on it are done: that stops what a timed-out turn left running.
        """
        with self._lock:
            # Not when the run was stopped, which stopped it.
            if server not in self._users:
                return
            self._users[server] -= 1
            done = self._users[server] == 0 and self._running.get(key) is not server
            if done:
                del self._users[server]
        if done:
            server.close()


def prompt(case: Case) -> str:
    """What the agent is asked for `case`: its question, then the columns its query must return."""
    text = case.question.strip()
    if case.columns:
        text += (
            "\n\nYour query must return these columns, named exactly so, with any others you"
            " need:\n"
        )
        for column in case.columns:
            text += f"- {column.name}"
            if column.description is not None:
                text += f": {column.description.strip()}"
            text += "\n"
    return text


@dataclass(frozen=True)
class ParsedAnswer:
    answer: str
    sql: str | None = None
    semantic: bool = False


def instructions(agent: Agent, contract: str) -> str:
    """The agent's instructions, rendered, then `contract`, how its harness has it answer."""
    if agent.instructions is None:
        return contract
    return f"{agent.instructions.strip()}\n\n{contract}"


def parse_answer(message: str) -> ParsedAnswer:
    """
    The answer and SQL in the agent's final message: the first JSON object in it that has them,
    alone or within other text. A message that holds none is the answer, with no SQL.
    """
    decoder = json.JSONDecoder()
    start = message.find("{")
    while start >= 0:
        try:
            value, _ = decoder.raw_decode(message, start)
        except ValueError:
            value = None
        if (
            type(value) is dict
            and type(value.get("answer")) is str
            and (value.get("sql") is None or type(value["sql"]) is str)
        ):
            sql = (value.get("sql") or "").strip()
            return ParsedAnswer(value["answer"], sql or None, value.get("semantic") is True)
        start = message.find("{", start + 1)
    return ParsedAnswer(message.strip())


@dataclass
class Transcript:
    """
    What dbt reads from a trial's session, as its harness's notifications have it: its tool
    calls and token usage. Each harness reads its own notifications (`read`); this one reads none.
    """

    session_id: str | None = None
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: Usage = field(default_factory=Usage)

    def read(self, notification: dict[str, Json]) -> None:
        pass

    def is_ours(self, session_id: Json) -> bool:
        """Whether it's this trial's session: subagents report under sessions of their own."""
        return self.session_id is not None and session_id == self.session_id

    def into_run(self, end: RunEnd, parsed: ParsedAnswer | None = None) -> AgentRun:
        """The trial's run, with what the agent answered, if it did."""
        run = AgentRun(end, usage=self.usage, tool_calls=self.tool_calls, thread_id=self.session_id)
        if parsed is None:
            return run
        return replace(run, answer=parsed.answer, sql=parsed.sql, semantic=parsed.semantic)


def count(counts: Json, key: str) -> int:
    """A token count, or 0 where it's missing."""
    value = get(counts, key)
    return value if type(value) is int else 0


def error_message(error: Json) -> str | None:
    """The text of an error, `{message, additionalDetails}`, or of a plain string."""
    if type(error) is str:
        return error
    message = get(error, "message")
    if type(message) is not str:
        return None
    details = get(error, "additionalDetails")
    return f"{message}: {details}" if type(details) is str and details else message


def get(value: Json, *keys: str) -> Json:
    """`value[key][...]`, or None where a value isn't an object or lacks the key."""
    for key in keys:
        if type(value) is not dict:
            return None
        value = value.get(key)
    return value


def text_of(value: Json) -> str | None:
    return value if type(value) is str else None


def tail(text: str) -> str:
    text = text.strip()
    # dbt v2 keeps one character more.
    kept = _STDERR_TAIL + 1
    return f"...{text[-kept:]}" if len(text) > kept else text


def on_path(executable: str) -> Path | None:
    """
    Where `executable` is on `PATH`, if it is: absolute, as trials run it from the project, where a
    relative `PATH` entry means another.
    """
    found = shutil.which(executable)
    return Path(found).absolute() if found else None


def is_older(version: str, least: str) -> bool | None:
    """Whether `version` comes before `least`, by semver precedence. None if it isn't a version."""

    def key(version: str) -> tuple[list[int], list[tuple[bool, int, str]] | None] | None:
        release, dash, pre = version.partition("-")
        parts = release.split(".")
        if len(parts) != 3 or not all(part.isdigit() for part in parts):
            return None
        # Numeric identifiers come before alphanumeric ones.
        ids = (
            [(False, int(id), "") if id.isdigit() else (True, 0, id) for id in pre.split(".")]
            if dash
            else None
        )
        return [int(part) for part in parts], ids

    ours, theirs = key(version), key(least)
    if ours is None or theirs is None:
        return None
    if ours[0] != theirs[0]:
        return ours[0] < theirs[0]
    # A release comes after its pre-releases.
    if ours[1] is None:
        return False
    if theirs[1] is None:
        return True
    return ours[1] < theirs[1]


# ---------------------------------------------------------------------------------------------
# The connection


@dataclass(frozen=True)
class Result:
    value: Json


class Failure(Enum):
    # The server answered with an error.
    ERROR = "error"
    # The trial's deadline passed first.
    TIMED_OUT = "timed out"
    # The server exited, or stopped writing, first.
    CLOSED = "closed"


@dataclass(frozen=True)
class Failed:
    """The server answered with an error, or a reply that isn't a result."""

    kind: Failure
    reason: str = ""

    def end(self, server: Server, agent: Agent, answering: bool) -> RunEnd:
        """
        How a reply other than a result ends a trial. Running out of time is the agent's failure
        once it has the question (`answering`), and the harness's before: a session it doesn't
        start in time says nothing about the agent. Either way the server is retired.
        """
        if self.kind is Failure.ERROR:
            return InfraError(f"{server.name} failed: {self.reason}")
        if self.kind is Failure.TIMED_OUT:
            server.retire()
            timeout = format_duration(agent.timeout)
            if answering:
                return AgentError(f"didn't answer within its timeout of {timeout}")
            return InfraError(
                f"{server.name} didn't start a session within the agent's timeout of {timeout}"
            )
        stderr = server.stderr_tail()
        return InfraError(f"{server.name} exited: {stderr}" if stderr else f"{server.name} exited")


Reply = Union[Result, Failed]
# What a conversation gets: the server's messages, then None once it has stopped writing.
_Messages = queue.Queue[Union[dict[str, Json], None]]


def answer(request: dict[str, Json]) -> dict[str, Json] | None:
    """
    The answer to a request of the server's own that every harness gets the same: approvals are
    declined, with the option that rejects whatever the harness calls it, or cancelled when there's
    none. None for any other request.
    """
    if request.get("method") != "session/request_permission":
        return None
    options = get(request, "params", "options")
    reject = next(
        (
            option_id
            for option in (options if type(options) is list else [])
            if type(kind := get(option, "kind")) is str
            and kind.startswith("reject")
            and type(option_id := get(option, "optionId")) is str
        ),
        None,
    )
    return {
        "outcome": {"outcome": "selected", "optionId": reject}
        if reject is not None
        else {"outcome": "cancelled"}
    }


def reply_to(
    request: dict[str, Json], answer: Callable[[dict[str, Json]], Json | None]
) -> dict[str, Json]:
    """
    The reply to a request of the server's own. A trial never asks a person anything: a request
    `answer` has no answer for gets an error.
    """
    result = answer(request)
    if result is not None:
        return {"jsonrpc": "2.0", "id": request.get("id"), "result": result}
    return {
        "jsonrpc": "2.0",
        "id": request.get("id"),
        "error": {"code": -32601, "message": "dbtsl eval runs agents without a person to ask"},
    }


def spawn(
    command: list[str] | tuple[str, ...], project_dir: Path, env: Mapping[str, str] | None = None
) -> subprocess.Popen[bytes]:
    """
    Starts a server's process in the project, in a process group of its own: `Server.close` kills
    the group, and with it what the process started.
    """
    return subprocess.Popen(
        command,
        cwd=project_dir,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=sys.platform != "win32",
    )


class Server:
    """
    A running ACP server, which trials share. A thread reads what it says: it answers the server's
    requests itself, and passes each reply to the conversation that asked, and each session's
    notifications to the conversation that started the session.
    """

    def __init__(
        self,
        process: subprocess.Popen[bytes],
        name: str,
        check: Callable[[Json], str | None],
        answer: Callable[[dict[str, Json]], Json | None] = answer,
    ) -> None:
        """
        `check` says why the server's reply to `initialize` isn't one dbt can work with, if it
        isn't; `answer` answers the server's own requests.
        """
        stdout, stderr = process.stdout, process.stderr
        assert stdout is not None, "spawned with pipes"
        assert stderr is not None, "spawned with pipes"
        self.name = name
        self._process = process
        self._check = check
        self._answer = answer
        self._stdin_lock = threading.Lock()
        self._lock = threading.Lock()
        self._conversations: dict[int, _Messages] = {}
        # The conversation each unanswered request came from.
        self._requests: dict[int, int] = {}
        # The conversation that started each session.
        self._sessions: dict[str, int] = {}
        self._exited = False
        self._next_id = 1
        self._retired = False
        # Whether a trial had the server initialized, and how that failed if it did.
        self._initialized = False
        self._initialize_failure: RunEnd | None = None
        self._initializing = threading.Lock()
        # Whether the server closes sessions (`session/close`), as it said when initialized.
        self._closes_sessions = False
        self._stderr: str | None = None
        self._stderr_closed = threading.Event()
        self._stdout_closed = threading.Event()
        threading.Thread(
            target=self._read, args=(stdout,), daemon=True, name="dbt_eval_acp"
        ).start()
        threading.Thread(
            target=self._read_stderr, args=(stderr,), daemon=True, name="dbt_eval_acp"
        ).start()

    def next_id(self) -> int:
        with self._lock:
            next_id, self._next_id = self._next_id, self._next_id + 1
        return next_id

    def exited(self) -> bool:
        """Whether the server has stopped writing, as it does when it exits."""
        with self._lock:
            return self._exited

    def takes_trials(self) -> bool:
        """Whether new trials may use the server: it's running, and no trial timed out on it."""
        return not self.exited() and not self._retired

    def retire(self) -> None:
        """
        Has new trials start another server. A turn that timed out can leave commands running:
        cancelling it doesn't stop them, but the server does as it exits, which it does once the
        trials still on it are done and the server is replaced.
        """
        self._retired = True

    def conversation(self) -> Conversation:
        """A new conversation, for one trial."""
        key = self.next_id()
        messages: _Messages = queue.Queue()
        with self._lock:
            # Once the server is gone, every call finds it gone.
            if self._exited:
                messages.put(None)
            else:
                self._conversations[key] = messages
        return Conversation(self, key, messages)

    def initialize(
        self, conversation: Conversation, agent: Agent, deadline: float
    ) -> RunEnd | None:
        """
        Initializes the server, the first time a trial needs it: the trials after read how that
        went. A trial that runs out of time waiting says nothing about the server, so the next one
        tries again.
        """
        with self._initializing:
            if self._initialized:
                return self._initialize_failure
            params: dict[str, Json] = {
                "protocolVersion": ACP_VERSION,
                "clientCapabilities": {},
                "clientInfo": {"name": "dbt", "version": dbt_version()},
            }
            reply = conversation.call("initialize", params, deadline, Transcript())
            failed: RunEnd | None
            if isinstance(reply, Result):
                reason = self._check(reply.value)
                failed = None if reason is None else InfraError(reason)
                capability = get(reply.value, "agentCapabilities", "sessionCapabilities", "close")
                self._closes_sessions = capability is not None
            else:
                failed = reply.end(self, agent, answering=False)
            if not (isinstance(reply, Failed) and reply.kind is Failure.TIMED_OUT):
                self._initialized, self._initialize_failure = True, failed
            return failed

    def end(self, run: AgentRun) -> None:
        """
        Ends a trial's session: closes it, if the server closes sessions; else cancels its turn,
        if it's still going, and the server keeps what's left of the session until it exits (see
        `retire`).
        """
        if run.thread_id is None:
            return
        if not self._closes_sessions and isinstance(run.end, AgentError):
            self.send(
                {
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": {"sessionId": run.thread_id},
                }
            )
        self.close_session(run.thread_id)

    def close_session(self, session_id: str) -> None:
        """
        Closes a session, if the server closes sessions, without waiting for its reply, which the
        reader drops: a server such as Claude Code's adapter runs a process for each session it
        keeps.
        """
        if self._closes_sessions:
            self.send(
                {
                    "jsonrpc": "2.0",
                    "id": self.next_id(),
                    "method": "session/close",
                    "params": {"sessionId": session_id},
                }
            )

    def send(self, message: Mapping[str, Json]) -> bool:
        line = json.dumps(message, separators=(",", ":")) + "\n"
        with self._stdin_lock:
            stdin = self._process.stdin
            if stdin is None or stdin.closed:
                return False
            try:
                stdin.write(line.encode())
                stdin.flush()
            except (OSError, ValueError):
                return False
        return True

    def close(self) -> None:
        """
        Stops the server: closes its stdin, which ends its sessions and the tools and MCP servers
        they started, and gives it `SHUTDOWN_GRACE` to finish. Then kills its process group,
        whether it finished or not: a launcher such as `npx` runs the server as its child, and a
        turn that ran out of time can leave its commands running.
        """
        with self._stdin_lock:
            if self._process.stdin is not None:
                with contextlib.suppress(OSError):
                    self._process.stdin.close()
        if sys.platform == "win32":
            try:
                self._process.wait(SHUTDOWN_GRACE)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait()
            return
        # It closes its stdout as it exits. Not reaped yet, it keeps its group's id its own, so
        # the kill can't reach another's. macOS refuses (EPERM) a group of zombies alone.
        self._stdout_closed.wait(SHUTDOWN_GRACE)
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(self._process.pid, signal.SIGKILL)
        self._process.wait()

    def stderr_tail(self) -> str:
        """Up to the last `_STDERR_TAIL` characters, once the server has closed it, waiting a while."""
        self._stderr_closed.wait(SHUTDOWN_GRACE)
        return tail(self._stderr or "")

    def forget(self, key: int) -> None:
        """Forgets a conversation: what the server still says about it goes nowhere."""
        with self._lock:
            self._conversations.pop(key, None)
            self._requests = {id: k for id, k in self._requests.items() if k != key}
            self._sessions = {id: k for id, k in self._sessions.items() if k != key}

    def track(self, request_id: int, key: int) -> None:
        with self._lock:
            self._requests[request_id] = key

    def _read(self, stdout: IO[bytes]) -> None:
        """Reads what the server says until it stops writing."""
        try:
            for raw in stdout:
                try:
                    message = json.loads(raw)
                except (ValueError, RecursionError):
                    continue
                if type(message) is not dict:
                    continue
                if "method" in message and "id" in message:
                    self.send(reply_to(message, self._answer))
                elif "method" in message:
                    self._notify(message)
                elif "id" in message:
                    self._reply(message)
        finally:
            # However reading ended, no reply is coming.
            with self._lock:
                self._exited = True
                for messages in self._conversations.values():
                    messages.put(None)
                self._conversations.clear()
            self._stdout_closed.set()

    def _reply(self, reply: dict[str, Json]) -> None:
        """
        Passes a reply to the conversation that sent the request. A reply that starts a session
        makes the session that conversation's, before the server can say anything about it.
        """
        with self._lock:
            request_id = reply.get("id")
            key = self._requests.pop(request_id, None) if type(request_id) is int else None
            if key is None:
                return
            session_id = get(reply, "result", "sessionId")
            if type(session_id) is str:
                self._sessions[session_id] = key
            messages = self._conversations.get(key)
        if messages is not None:
            messages.put(reply)

    def _notify(self, notification: dict[str, Json]) -> None:
        """
        Passes a notification to the conversation whose session it's about: `session/update`
        names the session, and Wizard's own events its thread, which is the same. Subagents
        report under sessions of their own, which no conversation started.
        """
        session_id = get(notification, "params", "sessionId")
        if type(session_id) is not str:
            session_id = get(notification, "params", "params", "threadId")
        with self._lock:
            key = self._sessions.get(session_id) if type(session_id) is str else None
            messages = self._conversations.get(key) if key is not None else None
        if messages is not None:
            messages.put(notification)

    def _read_stderr(self, stderr: IO[bytes]) -> None:
        """Reads the server's stderr to its end, keeping its last `_STDERR_KEPT` bytes."""
        kept = b""
        while chunk := stderr.read(8192):
            kept = (kept + chunk)[-_STDERR_KEPT:]
        self._stderr = kept.decode(errors="replace")
        self._stderr_closed.set()


class Conversation:
    """One trial's exchange with a server: the replies to its requests, and its notifications."""

    def __init__(self, server: Server, key: int, messages: _Messages) -> None:
        self._server = server
        self._key = key
        self._messages = messages

    def __enter__(self) -> Conversation:
        return self

    def __exit__(self, *_: object) -> None:
        self._server.forget(self._key)

    def call(
        self, method: str, params: dict[str, Json], deadline: float, reader: Transcript
    ) -> Reply:
        """Sends `method` and waits for its reply, reading its notifications with `reader`."""
        request_id = self._server.next_id()
        self._server.track(request_id, self._key)
        request: dict[str, Json] = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params,
        }
        if not self._server.send(request):
            return Failed(Failure.CLOSED)
        while True:
            try:
                message = self._messages.get(timeout=max(deadline - time.monotonic(), 0))
            except queue.Empty:
                return Failed(Failure.TIMED_OUT)
            if message is None:
                return Failed(Failure.CLOSED)
            if "method" in message:
                reader.read(message)
            elif message.get("id") == request_id:
                if "error" in message:
                    error = message["error"]
                    return Failed(Failure.ERROR, error_message(error) or json.dumps(error))
                return Result(message.get("result"))


def converse(
    server: Server,
    agent: Agent,
    transcript: Transcript,
    deadline: float,
    on_thread: Callable[[], None] | None,
    new_session: dict[str, Json],
    prompt: dict[str, Json],
    prepare: Callable[[Conversation, str], RunEnd | None] | None = None,
) -> Json | AgentRun:
    """
    Has the server answer a trial's question by `deadline`: initializes it, the first time, starts
    a session with `new_session`'s params, has `prepare` set it up, if it's given, and prompts it
    with `prompt`'s. The prompt's result, or the run that failed before it.
    """
    with server.conversation() as conversation:
        failed = server.initialize(conversation, agent, deadline)
        if failed is not None:
            return AgentRun(failed)
        session = conversation.call("session/new", new_session, deadline, transcript)
        if not isinstance(session, Result):
            return transcript.into_run(session.end(server, agent, answering=False))
        session_id = get(session.value, "sessionId")
        if type(session_id) is not str:
            return AgentRun(InfraError(f"{server.name} started no session"))
        transcript.session_id = session_id
        if prepare is not None and (failed := prepare(conversation, session_id)) is not None:
            # As a session that never started: it fails alike for each trial of the agent.
            server.close_session(session_id)
            return AgentRun(failed)
        if on_thread is not None:
            on_thread()
        prompted = conversation.call(
            "session/prompt", {"sessionId": session_id, **prompt}, deadline, transcript
        )
        if not isinstance(prompted, Result):
            return transcript.into_run(prompted.end(server, agent, answering=True))
    return prompted.value


# ---------------------------------------------------------------------------------------------
# Redaction

_REDACTED = "<redacted>"
# A name that holds a secret: a password, passphrase, secret, private key, API or access key, or
# token (but not a count of tokens).
_SECRET_NAME = r"[\w.-]*?(?:password|passphrase|secret|private_?key|api_?key|access_?key|token)"
# `name: value` or `name = value` where the name holds a secret, as YAML, TOML, JSON or an
# environment shows it.
_SECRET_SETTING = re.compile(
    rf"""\b({_SECRET_NAME})\b(\s*["']?\s*[:=]\s*)("[^"\n]*"|'[^'\n]*'|[^\s,;}}\n]+)""", re.I
)
# A JSON key that holds a secret.
_SECRET_KEY = re.compile(rf"^{_SECRET_NAME}$", re.I)
# A PEM private key.
_PRIVATE_KEY = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S
)


def redact(text: str) -> str:
    """`text` with the values of settings that hold secrets, and private keys, redacted."""
    text = _PRIVATE_KEY.sub(_REDACTED, text)
    return _SECRET_SETTING.sub(lambda match: f"{match[1]}{match[2]}{_REDACTED}", text)


def redact_json(value: Json) -> Json:
    """`redact` for JSON: a key that holds a secret has its value redacted, and every string is."""
    if type(value) is dict:
        return {
            key: _REDACTED if _SECRET_KEY.match(key) and item is not None else redact_json(item)
            for key, item in value.items()
        }
    if type(value) is list:
        return [redact_json(item) for item in value]
    if type(value) is str:
        return redact(value)
    return value


def tool_call(name: str, arguments: Json, output: str | None) -> ToolCall:
    """
    A tool call, redacted: what a tool read may hold credentials, such as a profile's password,
    and they go no further than here, neither to graders nor into `target/eval_trials.jsonl`.
    """
    return ToolCall(
        name, redact_json(_json_arguments(arguments)), None if output is None else redact(output)
    )


def _json_arguments(arguments: Json) -> Json:
    """A tool's arguments: a string that holds JSON is that JSON."""
    if type(arguments) is str:
        try:
            parsed = cast("Json", json.loads(arguments))
        except ValueError:
            return arguments
        return parsed
    return arguments


def content_text(items: Json) -> str | None:
    """The text of content items, joined, if there is any."""
    if type(items) is not list:
        return None
    texts = [text for item in items if type(text := get(item, "text")) is str]
    return "\n".join(texts) if texts else None


def dbt_version() -> str:
    from dbt.version import __version__  # noqa: PLC0415

    return str(__version__)
