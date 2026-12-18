"""
Wizard agents over the Agent Client Protocol: one headless Wizard session for each trial.

Ported from `wizard.rs`; see the package's docstring for what it does. Where it differs from
Rust, in how servers stop, the comments say so.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import os
import queue
import subprocess
import threading
import time
import weakref
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import timedelta
from importlib import metadata
from typing import Any, Union

from dbt_metricflow_sql.evals_v2._rust import as_u64, duration_text, trim
from dbt_metricflow_sql.evals_v2.spec import Agent, Case
from dbt_metricflow_sql.evals_v2.wizard.locate import (
    STDERR_TAIL,
    WIZARD_EXECUTABLE,
    check_version,
    default_home,
    find_binary,
    install,
    tail,
)
from dbt_metricflow_sql.evals_v2.wizard.transcript import (
    AgentError,
    AgentRun,
    Answered,
    InfraError,
    RunEnd,
    Transcript,
    error_message,
    field,
    parse_answer,
    strict_loads,
)

# The ACP version dbt speaks.
ACP_VERSION = 1

# The version of Wizard's own ACP extensions (`_meta["dbt.wizard/ext"]`) dbt reads.
WIZARD_EXT_VERSION = 1

# Where Wizard reads a session's own settings, and reports the thread it started.
THREAD_START = "dbt.wizard/threadStart"

# Where Wizard reads a prompt's own settings, and reports the turn it ran.
TURN_START = "dbt.wizard/turnStart"

# The provider of models that run on the dbt platform login. PR 10's `platform.py` will own it.
PROVIDER = "dbt"

# What Wizard is told about how to answer, after the agent's own instructions.
ANSWER_CONTRACT = (
    "You are answering one question about this dbt project's data, without a person to ask. "
    "When you have the answer, reply with only a JSON object and nothing else: "
    '{"answer": "<your answer, in words>", "sql": "<the one read-only query whose result '
    "supports your answer, or null>\"}. The query must run as is on the project's warehouse: use "
    "fully qualified relation names, and no Jinja."
)

# How long Wizard has to stop once dbt is done with it, before dbt kills it, in seconds.
SHUTDOWN_GRACE = 3.0

# How many bytes of Wizard's stderr dbt keeps, enough for `STDERR_TAIL` characters: a server that
# runs many sessions can write far more.
STDERR_KEPT = 4 * STDERR_TAIL

# Held while a Wizard is spawned. Python closes the descriptors a child would inherit, so this
# only keeps Rust's order.
SPAWN_LOCK = threading.Lock()


def _version() -> str:
    try:
        return metadata.version("dbt-metricflow-sql")
    except metadata.PackageNotFoundError:
        return "unknown"


# ---------------------------------------------------------------------------------------------
# What Wizard did with a request


@dataclass(frozen=True)
class _Result:
    value: Any


@dataclass(frozen=True)
class _Error:
    """It answered with an error."""

    message: str


@dataclass(frozen=True)
class _TimedOut:
    """The trial's deadline passed first."""


@dataclass(frozen=True)
class _Closed:
    """Wizard exited, or stopped writing, first."""


_Reply = Union[_Result, _Error, _TimedOut, _Closed]


def _end(reply: _Reply, server: _Server, agent: Agent, answering: bool) -> RunEnd:
    """
    How a reply other than a result ends a trial. Running out of time is the agent's failure once
    it has the question (`answering`), and Wizard's before: a session Wizard doesn't start in time
    says nothing about the agent. Either way the server is retired.
    """
    if isinstance(reply, _Error):
        return InfraError(f"{WIZARD_EXECUTABLE} failed: {reply.message}")
    if isinstance(reply, _TimedOut):
        server.retire()
        timeout = duration_text(agent.timeout)
        if answering:
            return AgentError(f"didn't answer within its timeout of {timeout}")
        return InfraError(
            f"{WIZARD_EXECUTABLE} didn't start a session within the agent's timeout of {timeout}"
        )
    stderr = server.stderr.last()
    return InfraError(
        f"{WIZARD_EXECUTABLE} exited: {stderr}" if stderr else f"{WIZARD_EXECUTABLE} exited"
    )


def _into_run(
    reply: _Reply, server: _Server, agent: Agent, answering: bool, transcript: Transcript
) -> AgentRun:
    """The trial, ended by a reply other than a result."""
    return transcript.into_run(_end(reply, server, agent, answering))


# ---------------------------------------------------------------------------------------------
# The pipes


class _Stdin:
    """Wizard's stdin, which conversations and the reader write to, a message at a time."""

    def __init__(self, pipe: Any) -> None:
        self._lock = threading.Lock()
        self._pipe = pipe

    def send(self, message: Any) -> bool:
        with self._lock:
            if self._pipe is None:
                return False
            try:
                try:
                    text = json.dumps(message, separators=(",", ":"), ensure_ascii=False)
                    data = (text + "\n").encode("utf-8")
                except UnicodeEncodeError:
                    # A lone surrogate: escaped, it is still JSON.
                    data = (json.dumps(message, separators=(",", ":")) + "\n").encode("utf-8")
                self._pipe.write(data)
                self._pipe.flush()
            except (OSError, ValueError):
                return False
            return True

    def close(self) -> None:
        """Closes it, which has Wizard exit."""
        with self._lock:
            pipe, self._pipe = self._pipe, None
        if pipe is not None:
            with contextlib.suppress(OSError, ValueError):
                pipe.close()


class _Stderr:
    """The end of what Wizard wrote to stderr, once it has closed it."""

    def __init__(self) -> None:
        self._text: str | None = None
        self._closed = threading.Event()

    def read(self, pipe: Any) -> None:
        """Reads `pipe` to its end, keeping its last `STDERR_KEPT` bytes."""
        kept = bytearray()
        try:
            while True:
                chunk = pipe.read1(8192)
                if not chunk:
                    break
                kept.extend(chunk)
                if len(kept) > 2 * STDERR_KEPT:
                    del kept[: len(kept) - STDERR_KEPT]
        except (OSError, ValueError):
            pass
        finally:
            with contextlib.suppress(OSError, ValueError):
                pipe.close()
            self._text = bytes(kept).decode("utf-8", errors="replace")
            self._closed.set()

    def last(self) -> str:
        """
        Up to the last `STDERR_TAIL` characters, once Wizard has closed it, waiting up to
        `SHUTDOWN_GRACE` for that.
        """
        self._closed.wait(SHUTDOWN_GRACE)
        text = self._text
        return tail(text) if text is not None else ""


# ---------------------------------------------------------------------------------------------
# Routing

# What a conversation reads: Wizard's messages, then `None` once Wizard is gone.
_Messages = "queue.Queue[dict[str, Any] | None]"


class _Routes:
    """Which conversation gets each of Wizard's messages."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.conversations: dict[int, queue.Queue[dict[str, Any] | None]] = {}
        # The conversation each unanswered request came from.
        self.requests: dict[int, int] = {}
        # The conversation that started each session.
        self.sessions: dict[str, int] = {}
        # Whether Wizard has stopped writing.
        self.exited = False

    def open(self, key: int) -> queue.Queue[dict[str, Any] | None]:
        messages: queue.Queue[dict[str, Any] | None] = queue.Queue()
        with self.lock:
            # Once Wizard is gone, the conversation starts closed, and every call finds it so.
            if self.exited:
                messages.put(None)
            else:
                self.conversations[key] = messages
        return messages

    def forget(self, key: int) -> None:
        """Forgets a conversation: what Wizard still says about it goes nowhere."""
        with self.lock:
            self.conversations.pop(key, None)
            self.requests = {id: k for id, k in self.requests.items() if k != key}
            self.sessions = {session: k for session, k in self.sessions.items() if k != key}

    def expect(self, id: int, key: int) -> None:
        with self.lock:
            self.requests[id] = key

    def reply(self, reply: dict[str, Any]) -> None:
        """
        Passes a reply to the conversation that sent the request. A reply that starts a session
        makes the session that conversation's, before Wizard can say anything about it.
        """
        with self.lock:
            id = as_u64(reply.get("id"))
            key = None if id is None else self.requests.pop(id, None)
            if key is None:
                return
            session_id = field(reply, "result", "sessionId")
            if isinstance(session_id, str):
                self.sessions[session_id] = key
            conversation = self.conversations.get(key)
            if conversation is not None:
                conversation.put(reply)

    def notify(self, notification: dict[str, Any]) -> None:
        """
        Passes a notification to the conversation whose session it's about: `session/update`
        names the session, and Wizard's own events its thread, which is the same. Wizard's
        subagents report under sessions of their own, which no conversation started.
        """
        params = notification.get("params")
        session_id = field(params, "sessionId")
        if not isinstance(session_id, str):
            session_id = field(params, "params", "threadId")
        if not isinstance(session_id, str):
            return
        with self.lock:
            key = self.sessions.get(session_id)
            conversation = None if key is None else self.conversations.get(key)
            if conversation is not None:
                conversation.put(notification)

    def exit(self) -> None:
        """Tells every conversation Wizard is gone."""
        with self.lock:
            self.exited = True
            for conversation in self.conversations.values():
                conversation.put(None)
            self.conversations.clear()


def answer(request: dict[str, Any]) -> dict[str, Any]:
    """
    Wizard's answer to a request of its own. A trial never asks a person anything: approvals are
    declined, with the option that rejects whatever Wizard calls it, or cancelled when there's
    none, and a question for the user gets an error.
    """
    result: dict[str, Any] | None = None
    method = field(request, "method")
    if method == "session/request_permission":
        options = field(request, "params", "options")
        reject = None
        for option in options if isinstance(options, list) else []:
            kind = field(option, "kind")
            if isinstance(kind, str) and kind.startswith("reject"):
                reject = option
                break
        option_id = field(reject, "optionId")
        if isinstance(option_id, str):
            result = {"outcome": {"outcome": "selected", "optionId": option_id}}
        else:
            result = {"outcome": {"outcome": "cancelled"}}
    elif method == "_dbt/request":
        kind = field(request, "params", "request", "type")
        if kind == "validationGate":
            # Validation is off.
            result = {"level": None}
        elif kind == "mcpServerElicitationRequest":
            result = {"action": "cancel", "content": None, "_meta": None}
    if result is not None:
        return {"jsonrpc": "2.0", "id": request.get("id"), "result": result}
    return {
        "jsonrpc": "2.0",
        "id": request.get("id"),
        "error": {
            "code": -32601,
            # `dbtsl eval`, where dbt v2 says `dbt eval`.
            "message": "dbtsl eval runs agents without a person to ask",
        },
    }


def _read(stdout: Any, stdin: _Stdin, routes: _Routes) -> None:
    """Reads what Wizard says until it stops writing."""
    try:
        for raw in iter(stdout.readline, b""):
            try:
                message = strict_loads(raw.decode("utf-8", errors="replace"))
            except (ValueError, RecursionError):
                continue
            if not isinstance(message, dict):
                continue
            if "method" in message and "id" in message:
                stdin.send(answer(message))
            elif "method" in message:
                routes.notify(message)
            elif "id" in message:
                routes.reply(message)
    except (OSError, ValueError):
        pass
    finally:
        # Tells the conversations Wizard is gone.
        routes.exit()
        with contextlib.suppress(OSError, ValueError):
            stdout.close()


class _Conversation:
    """One trial's exchange with a server: the replies to its requests, and its session's
    notifications."""

    def __init__(
        self, server: _Server, key: int, messages: queue.Queue[dict[str, Any] | None]
    ) -> None:
        self.server = server
        self.key = key
        self.messages = messages
        self._closed = False

    def call(self, method: str, params: Any, deadline: float, transcript: Transcript) -> _Reply:
        """
        Sends `method` and waits for its reply, reading the session's notifications into
        `transcript` meanwhile.
        """
        if self._closed:
            return _Closed()
        id = self.server.next_id()
        self.server.routes.expect(id, self.key)
        request = {"jsonrpc": "2.0", "id": id, "method": method, "params": params}
        if not self.server.stdin.send(request):
            return _Closed()
        while True:
            # A message that's already waiting is read even once the deadline has passed.
            try:
                message = self.messages.get(timeout=max(deadline - time.monotonic(), 0))
            except queue.Empty:
                return _TimedOut()
            if message is None:
                self._closed = True
                return _Closed()
            if "method" in message:
                transcript.read(message)
            elif "id" in message and as_u64(message["id"]) == id:
                if "error" in message:
                    error = message["error"]
                    text = error_message(error)
                    if text is None:
                        text = json.dumps(error, separators=(",", ":"), ensure_ascii=False)
                    return _Error(text)
                return _Result(message.get("result"))

    def close(self) -> None:
        self.server.routes.forget(self.key)


# ---------------------------------------------------------------------------------------------
# A server


class _Server:
    """
    A running `dbt-wizard acp`, which trials share. A thread reads what Wizard says: it answers
    Wizard's requests itself, and passes each reply to the conversation that asked, and each
    session's notifications to the conversation that started the session.

    Where Rust stops a server when the last reference to it drops, this stops it once it has been
    released (retired, replaced or closed) and its last trial has ended, on a thread of its own.
    """

    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        self.process = process
        assert process.stdin is not None
        assert process.stdout is not None
        assert process.stderr is not None
        self.stdin = _Stdin(process.stdin)
        self.routes = _Routes()
        self.stderr = _Stderr()
        # Numbers requests and conversations.
        self._ids = itertools.count(1)
        self._ids_lock = threading.Lock()
        # How initializing the server went, once a trial had Wizard do it.
        self._initialize_lock = threading.Lock()
        self._initialized = False
        self._initialized_end: RunEnd | None = None
        self._state = threading.Lock()
        # Whether a trial timed out on the server, so new trials start another.
        self._retired = False
        # The trials using the server.
        self._trials = 0
        # Whether nothing new will use the server: it is retired, replaced or closed.
        self._released = False
        # Whether the server has started stopping, and whether it has stopped.
        self._stopping = False
        self._stopped = threading.Event()
        threading.Thread(
            target=_read, args=(process.stdout, self.stdin, self.routes), daemon=True
        ).start()
        threading.Thread(target=self.stderr.read, args=(process.stderr,), daemon=True).start()

    def next_id(self) -> int:
        with self._ids_lock:
            return next(self._ids)

    def exited(self) -> bool:
        """Whether Wizard has stopped writing, as it does when it exits."""
        with self.routes.lock:
            return self.routes.exited

    def acquire(self) -> bool:
        """
        Starts a trial on the server, if new trials may use it: Wizard is running, no trial timed
        out on it, and it wasn't released.
        """
        exited = self.exited()
        with self._state:
            if self._retired or self._released or exited:
                return False
            self._trials += 1
            return True

    def start_trial(self) -> None:
        """Starts a trial on a server that was just made."""
        with self._state:
            self._trials += 1

    def finish_trial(self) -> None:
        with self._state:
            self._trials -= 1
            self._stop_if_done()

    def release(self) -> None:
        """Has the server stop once the trials still on it are done."""
        with self._state:
            self._released = True
            self._stop_if_done()

    def retire(self) -> None:
        """
        Has new trials start another server. A turn that timed out can leave commands running:
        cancelling it doesn't stop them, but Wizard does as it exits, which it does once the
        trials still on it are done.
        """
        with self._state:
            self._retired = True
            self._released = True

    def _stop_if_done(self) -> None:
        if self._released and self._trials <= 0 and not self._stopping:
            self._stopping = True
            # A thread of its own, so no lock is held for the grace period.
            threading.Thread(target=self.shutdown, name="wizard-shutdown").start()

    def wait_stopped(self) -> None:
        """
        Waits until Wizard has stopped. A released server stops once its last trial ends, so
        this waits for the trials still on it too.
        """
        self._stopped.wait()

    def shutdown(self) -> None:
        """
        Stops Wizard: closes its stdin, which ends its sessions and the tools and MCP servers
        they started. Kills it if it hasn't exited within `SHUTDOWN_GRACE`.
        """
        try:
            self.stdin.close()
            try:
                self.process.wait(timeout=SHUTDOWN_GRACE)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        finally:
            self._stopped.set()

    def conversation(self) -> _Conversation:
        """A new conversation, for one trial."""
        key = self.next_id()
        return _Conversation(self, key, self.routes.open(key))

    def initialize(
        self, conversation: _Conversation, agent: Agent, deadline: float
    ) -> RunEnd | None:
        """
        Has Wizard initialize the server, the first time a trial needs it: the trials after read
        how that went. A trial that runs out of time waiting says nothing about the server, so
        the next one tries again.
        """
        with self._initialize_lock:
            if self._initialized:
                return self._initialized_end
            reply = conversation.call(
                "initialize",
                {
                    "protocolVersion": ACP_VERSION,
                    "clientCapabilities": {},
                    "clientInfo": {"name": "dbt-metricflow-sql", "version": _version()},
                },
                deadline,
                Transcript(),
            )
            end: RunEnd | None
            if isinstance(reply, _Result):
                problem = check_initialized(reply.value)
                end = None if problem is None else InfraError(problem)
            else:
                end = _end(reply, self, agent, False)
            if not isinstance(reply, _TimedOut):
                self._initialized = True
                self._initialized_end = end
            return end

    def end(self, run: AgentRun) -> None:
        """
        Ends a trial's session: cancels its turn, if it's still going. Wizard keeps what's left
        of the session, which is ephemeral, until it exits (see `retire`).
        """
        if run.thread_id is not None and isinstance(run.end, AgentError):
            self.stdin.send(
                {
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": {"sessionId": run.thread_id},
                }
            )


# ---------------------------------------------------------------------------------------------
# The Wizard CLI


@dataclass(frozen=True)
class _Launch:
    """
    What a server is started with for an agent, besides what every server is: the agent's
    `api_base`, which Wizard reads only as it starts.
    """

    args: tuple[str, ...] = ()
    env: tuple[tuple[str, str], ...] = ()

    @staticmethod
    def of(agent: Agent) -> _Launch:
        if agent.api_base is None:
            return _Launch()
        provider, slash, _ = agent.ai_model.partition("/")
        if slash and provider == "anthropic":
            return _Launch(env=(("DBT_WIZARD_ANTHROPIC_BASE_URL", agent.api_base),))
        return _Launch(args=("-c", config_override("openai_base_url", agent.api_base)))


@dataclass(frozen=True)
class Wizard:
    """The Wizard CLI, and the home it keeps its state in."""

    binary: str
    home: str
    # Whether Wizard is told its home through `DBT_WIZARD_HOME`. Wizard reads its dbt platform
    # login from under `DBT_WIZARD_HOME` when that's set, instead of from where
    # `dbt-wizard login` saves it, so the default home is left for Wizard to find.
    set_home: bool = False

    @staticmethod
    def locate() -> Wizard:
        """
        The installed Wizard CLI, found as `dbt` finds it, and installed if it isn't there.
        Raises `WizardNotFound` if it can't be, or is older than `MIN_VERSION`.
        """
        binary = find_binary()
        if binary is None:
            binary = install()
        check_version(binary)
        return Wizard(binary=binary, home=default_home(), set_home=False)

    @staticmethod
    def at(binary: str | os.PathLike[str], home: str | os.PathLike[str]) -> Wizard:
        """The Wizard CLI at `binary`, keeping its state under `home`."""
        return Wizard(binary=os.fspath(binary), home=os.fspath(home), set_home=True)

    def platform_sessions(self) -> str | None:
        """
        Where Wizard reads its dbt platform login: under its home when it's told one, else where
        `dbt login` and `dbt-wizard login` save it (`None`, `~/.dbt/oauth_sessions.json`).
        """
        if self.set_home or os.environ.get("DBT_WIZARD_HOME"):
            return os.path.join(self.home, ".dbt", "oauth_sessions.json")
        return None

    def servers(self, project_dir: str | os.PathLike[str]) -> Servers:
        """
        The servers that trials from `project_dir` share. Each starts when a trial first needs
        it, and stops with `Servers.close`.
        """
        return Servers(self, os.fspath(project_dir))

    def spawn(self, launch: _Launch, project_dir: str) -> _Server:
        environment = dict(os.environ)
        environment.update(launch.env)
        if self.set_home:
            environment["DBT_WIZARD_HOME"] = self.home
        with SPAWN_LOCK:
            process = subprocess.Popen(
                [self.binary, "acp", "--session-source", "exec", *launch.args],
                env=environment,
                cwd=project_dir,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        return _Server(process)


class _ServersClosed(Exception):
    """A trial asked for a server after `Servers.close`."""


class _Pool:
    """
    The servers a `Servers` started. Apart from it, so it can be closed once the `Servers` is
    gone.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running: dict[_Launch, _Server] = {}
        self.all: list[_Server] = []
        self.closed = False

    def close(self) -> None:
        with self.lock:
            self.closed = True
            servers = list(self.all)
        for server in servers:
            server.release()
        for server in servers:
            server.wait_stopped()


class Servers:
    """
    The `dbt-wizard acp` servers an invocation's trials share: one for each way agents need
    Wizard started, which is one unless agents set their own `api_base`.

    Use it as a context manager, or call `close`.
    """

    def __init__(self, wizard: Wizard, project_dir: str) -> None:
        self._wizard = wizard
        self._project_dir = project_dir
        self._pool = _Pool()
        # Rust's `Drop`: a `Servers` that is collected, or still open as Python exits, is closed,
        # so a runner that forgets to close it doesn't leave a Wizard running.
        self._close = weakref.finalize(self, self._pool.close)

    def __enter__(self) -> Servers:
        return self

    def __exit__(self, *exception: object) -> None:
        self.close()

    def close(self) -> None:
        """
        Stops every server once its trials are done, in parallel, and waits for them: for the
        trials still running too, as Rust's last `Servers` drops only once its trials are done.
        """
        self._close()

    def run(self, agent: Agent, question: str) -> AgentRun:
        """Runs `agent` once on `question`. Blocking."""
        return self.run_reporting_thread(agent, question, lambda: None)

    def run_reporting_thread(
        self, agent: Agent, question: str, on_thread: Callable[[], None]
    ) -> AgentRun:
        """
        `run`, calling `on_thread` as soon as Wizard starts the trial's session, if it does:
        before it has seen the question.
        """
        started = time.monotonic()
        deadline = started + agent.timeout.total_seconds()
        run: AgentRun
        try:
            server = self._acquire(_Launch.of(agent))
        except _ServersClosed:
            run = AgentRun.ended(InfraError("the Wizard servers were closed"))
        except OSError as error:
            run = AgentRun.ended(InfraError(f"couldn't run {self._wizard.binary}: {error}"))
        else:
            try:
                run = converse(server, agent, question, self._project_dir, deadline, on_thread)
                server.end(run)
            finally:
                server.finish_trial()
        run = replace(run, duration=timedelta(seconds=time.monotonic() - started))
        max_tokens = agent.max_tokens
        if (
            isinstance(run.end, Answered)
            and max_tokens is not None
            and run.usage.total() > max_tokens
        ):
            run = replace(
                run,
                end=AgentError(
                    f"used {run.usage.total()} tokens, over the agent's max_tokens of {max_tokens}"
                ),
            )
        return run

    def _acquire(self, launch: _Launch) -> _Server:
        """
        The server `launch` describes, with a trial started on it: the running one, or a new one
        if it isn't running or was retired.
        """
        pool = self._pool
        with pool.lock:
            if pool.closed:
                raise _ServersClosed
            old = pool.running.get(launch)
            if old is not None and old.acquire():
                return old
            server = self._wizard.spawn(launch, self._project_dir)
            server.start_trial()
            pool.running[launch] = server
            pool.all.append(server)
        if old is not None:
            old.release()
        return server


# ---------------------------------------------------------------------------------------------
# One trial


def converse(
    server: _Server,
    agent: Agent,
    question: str,
    project_dir: str,
    deadline: float,
    on_thread: Callable[[], None],
) -> AgentRun:
    """Has Wizard answer `question` as `agent`, by `deadline`, in a session of its own on
    `server`."""
    conversation = server.conversation()
    try:
        return _converse(conversation, server, agent, question, project_dir, deadline, on_thread)
    finally:
        conversation.close()


def _converse(
    conversation: _Conversation,
    server: _Server,
    agent: Agent,
    question: str,
    project_dir: str,
    deadline: float,
    on_thread: Callable[[], None],
) -> AgentRun:
    failed = server.initialize(conversation, agent, deadline)
    if failed is not None:
        return AgentRun.ended(failed)

    transcript = Transcript()
    thread_start: dict[str, Any] = {
        "model": agent.ai_model,
        # Tools that can change the project or the warehouse (`dbt_warehouse_mutate`, `dbt_run`,
        # ...) ask first, and dbt declines (`answer`). Under `never` they'd run without asking.
        "approvalPolicy": "on-request",
        "sandbox": "read-only",
        "developerInstructions": developer_instructions(agent),
        "ephemeral": True,
        "validationEnabled": False,
    }
    # Named, a provider's models run on its key, whichever providers Wizard has turned on. A
    # `dbt/` model runs on Wizard's dbt platform login, as `dbt-wizard login` set it up.
    provider, slash, _ = agent.ai_model.partition("/")
    if slash and provider != PROVIDER:
        thread_start["modelProvider"] = provider
    if agent.reasoning_effort is not None:
        thread_start["config"] = {"model_reasoning_effort": agent.reasoning_effort}
    session = conversation.call(
        "session/new",
        {
            "cwd": os.path.abspath(project_dir),
            "mcpServers": [],
            "_meta": {THREAD_START: thread_start},
        },
        deadline,
        transcript,
    )
    if not isinstance(session, _Result):
        return _into_run(session, server, agent, False, transcript)
    session_id = field(session.value, "sessionId")
    if not isinstance(session_id, str):
        return AgentRun.ended(InfraError(f"{WIZARD_EXECUTABLE} started no session"))
    transcript.session_id = session_id
    on_thread()

    prompted = conversation.call(
        "session/prompt",
        {
            "sessionId": transcript.session_id,
            "prompt": [],
            "_meta": {
                TURN_START: {
                    "input": [{"type": "text", "text": question, "text_elements": []}],
                    "outputSchema": answer_schema(),
                }
            },
        },
        deadline,
        transcript,
    )
    if not isinstance(prompted, _Result):
        return _into_run(prompted, server, agent, True, transcript)
    turn = field(prompted.value, "_meta", TURN_START)

    final_message: str | None = None
    items = field(turn, "items")
    if isinstance(items, list):
        last = next(
            (item for item in reversed(items) if field(item, "type") == "agentMessage"), None
        )
        text = field(last, "text")
        final_message = text if isinstance(text, str) else None
    if final_message is None:
        final_message = transcript.final_message

    status = field(turn, "status")
    end: RunEnd
    if status == "failed":
        reason = error_message(field(turn, "error"))
        if reason is None:
            reason = transcript.error
        if reason is None:
            reason = "the turn failed"
        end = InfraError(f"{WIZARD_EXECUTABLE} failed: {reason}")
    elif status == "interrupted":
        end = AgentError("was stopped")
    elif final_message is not None:
        end = Answered()
    else:
        end = AgentError("ended without an answer")
    answer_text: str | None = None
    sql: str | None = None
    if isinstance(end, Answered) and final_message is not None:
        answer_text, sql = parse_answer(final_message)
    return transcript.into_run(end, answer_text, sql)


def check_initialized(reply: Any) -> str | None:
    """
    Checks that Wizard speaks the ACP, and the extensions to it, that dbt reads. Returns what is
    wrong, if anything.
    """
    version = field(reply, "agentInfo", "version")
    if not isinstance(version, str):
        version = "unknown"
    protocol = as_u64(field(reply, "protocolVersion"))
    extensions = as_u64(field(reply, "_meta", "dbt.wizard/ext"))
    if protocol == ACP_VERSION and extensions == WIZARD_EXT_VERSION:
        return None
    return (
        f"{WIZARD_EXECUTABLE} {version} speaks ACP {'?' if protocol is None else protocol} with "
        f"Wizard extensions {'?' if extensions is None else extensions}, but dbtsl eval needs "
        f"ACP {ACP_VERSION} with extensions {WIZARD_EXT_VERSION}; run "
        f"`{WIZARD_EXECUTABLE} update`, then run the evals again"
    )


def answer_schema() -> dict[str, Any]:
    """The JSON Schema of Wizard's final message."""
    return {
        "type": "object",
        "properties": {
            "answer": {"type": "string"},
            "sql": {"type": ["string", "null"]},
        },
        "required": ["answer", "sql"],
        "additionalProperties": False,
    }


def prompt(case: Case) -> str:
    """
    What Wizard is asked for `case`: its question, then the columns its query must return, when
    the case names them.
    """
    text = trim(case.question)
    if case.columns:
        text += (
            "\n\nYour query must return these columns, named exactly so, with any others you "
            "need:\n"
        )
        for column in case.columns:
            text += "- " + column.name
            if column.description is not None:
                text += ": " + trim(column.description)
            text += "\n"
    return text


def developer_instructions(agent: Agent) -> str:
    """The agent's instructions, rendered, then how to answer."""
    text = ""
    if agent.instructions is not None:
        text += trim(agent.instructions) + "\n\n"
    return text + ANSWER_CONTRACT


def config_override(key: str, value: str) -> str:
    """
    A `-c key=value` override, with `value` as a TOML string. A JSON string is a valid TOML basic
    string.
    """
    return f"{key}={json.dumps(value, ensure_ascii=False)}"
