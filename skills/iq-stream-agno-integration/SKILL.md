---
name: iq-stream-agno-integration
description: Wires iq-stream-agno into a Python application built with Agno (agents, teams, workflows, or AgentOS), so that a run is published to an IQ-Stream server and the browser reads it over Server-Sent Events, keeps it when the connection drops and resumes it after a reload. Covers wrapping run(stream=True) and arun(stream=True) with publish and apublish, starting runs from a route with start_run, the AgentOS interface, choosing Agno's event JSON or AG-UI events, saving the answer before the close, paused runs and continue_run, cancellation, and the page. Use when the user asks to add IQ-Stream, or resumable or background streaming of an agent's answer, to an Agno application.
---

# Integrating IQ-Stream with Agno

`iq-stream-agno` (import `iq_stream_agno`) wraps the iterator Agno returns from `run(stream=True)` / `arun(stream=True)`: every event goes on to the application's code unchanged, becomes a frame on the stream as it arrives, and the stream is closed when the run ends, with `end` or `fail` decided by the root run's own ending. It works for an `Agent`, a `Team` and a `Workflow`, and adds a helper that starts a run from a route and an AgentOS interface.

This skill covers what the adapter adds. Configuring `IQClient`, minting tickets, keeping a run alive and the readers in the page belong to the core package: when the `iq-stream-integration` skill is available, read it too. This skill does not prescribe where the code goes: follow the application's conventions for routing, configuration, authentication and file layout, and treat the snippets as the shape of each call.

The README of the installed version is the reference for anything not covered here:

```sh
python -c "import importlib.metadata as m; print(m.metadata('iq-stream-agno')['Description'])"
```

Online: https://github.com/iq-stream/iq-stream-python/tree/main/packages/iq-stream-agno

## The flow

1. The page posts the user's message to a route of the backend.
2. The route mints a ticket, starts the Agno run in the background with the adapter, and answers with the ticket (plus the run's `runId` and `sessionId` when it uses `start_run`).
3. The adapter publishes each Agno event while the run goes on and closes the stream when the root run ends.
4. The page reads the stream. After a reload it asks for a ticket for the run in flight; after the close it loads the run from Agno's storage.

## Before writing code

Read the application first; ask the user only what the code does not answer.

- **How is the agent served?** Through AgentOS (`AgentOS(...).get_app()`): the `IQStream` interface mounts the routes. Through the application's own FastAPI or other routes: `start_run()` or `apublish()`. From a script, a worker or sync code: `publish()`.
- **Where is the run started, and with what?** Find the `run()` / `arun()` call. It must stream with events: `stream=True, stream_events=True`. Agno's `background=True` runs are not covered (`start_run()` gives the same independence from the browser).
- **Does the entity have a `db`?** Agno stores a run before it yields the event that ends it, so with a `db` the answer is saved before the close line and a late page can load it. Without one, the application saves it in `before_close`.
- **What does the page render with?** Agno's own event objects (Agent UI style, or rendering of its own) take the default `"agno"` protocol; CopilotKit or another AG-UI front end takes `"ag-ui"`.
- **Does a run pause for a human** (tools that require confirmation or user input)? The answer continues the run on a new stream.
- **One process or several?** `Agent.cancel_run()` reaches the process running the agent only through Agno's cancellation manager; several processes need its Redis manager.

## Choose the protocol

| `protocol` | A frame is | The page reads it with |
| --- | --- | --- |
| `"agno"` (default) | `event.to_dict()` as JSON, the objects AgentOS writes after `data:` (`{"event": "RunContent", "content": ..., "run_id": ...}`) | `frames(ticket.url, { parse: JSON.parse })` or `subscribe()` from `@iq-stream/iq-stream/client`, or a bare `EventSource` |
| `"ag-ui"` (extra `[ag-ui]`) | an AG-UI event, from Agno's own converter | `StreamAgent` from `@iq-stream/iq-stream/ag-ui` |

There is no AI SDK (`useChat`) format: Agno has no converter to it.

## 1. Install

Add `iq-stream-agno` with the application's package manager (it brings `iq-stream`); `iq-stream-agno[ag-ui]` for AG-UI, `iq-stream-agno[os]` for the AgentOS interface. It needs `agno` 2.9 or later, below 4. Configure one `IQClient` per process as the core skill describes (`IQ_STREAM_URL`, `IQ_STREAM_PUBLIC_URL`, `IQ_STREAM_APP_KEY`, `IQ_STREAM_APP_SECRET`).

## 2. Publish the run

**From a route of the application** (on a running event loop), `start_run()` does it all: it creates the publisher, starts `entity.arun(input, stream=True, stream_events=True, ...)` in a task that publishes it, and returns at once:

```python
from iq_stream_agno import start_run

handle = start_run(iq, agent, message, session_id=session_id, user_id=user_id)   # extra kwargs go to arun()
remember(session_id, handle)          # for the resume and cancel routes
return handle.to_dict()               # streamId, token, url, expiresAt, runId, sessionId
```

`handle.task` resolves to a `RunSummary` (`outcome`, `status`, `run_id`, `session_id`, `error`...) and never raises the run's error. `continue_run(iq, agent, run_id=..., session_id=..., requirements=...)` publishes the next leg of a paused run on a new stream. Options of the wrapper go in `publish_options={...}`.

**Wrapping an iterator yourself**, in a worker or where the code still reads the events:

```python
from iq_stream_agno import publish, apublish

events = agent.run(message, stream=True, stream_events=True, session_id=session_id)
for event in publish(events, iq.publisher(ticket.stream_id)):
    ...                                # Agno's events, unchanged

# asyncio:
events = agent.arun(message, stream=True, stream_events=True, session_id=session_id)
async for event in apublish(events, iq.apublisher(ticket.stream_id)):
    ...
```

Iterate the wrapper to its end, or close it: the stream is closed in its `finally` block, and a caller that stops early closes it with `fail` (Agno then stores an `arun()` as cancelled, and a sync `run()` not at all).

**With AgentOS**, add the interface; it mounts `POST /iq/runs`, `POST /iq/agui` (with `[ag-ui]`), `POST /iq/runs/{run_id}/continue` and `POST /iq/runs/{run_id}/cancel`, each answering with the ticket, gated by AgentOS's own run scopes and user checks:

```python
from agno.os import AgentOS
from iq_stream_agno.os import IQStream

agent_os = AgentOS(agents=[agent], interfaces=[IQStream(iq, agent=agent)])   # or team=..., workflow=...
app = agent_os.get_app()
```

On agno 2.x, call `await interface.aclose()` from the application's lifespan, which that version does not do for interfaces.

What to respect:

- **The root run decides the close line.** Completed: `end`. Paused for a human (`RunPaused`): `end`, and the answer continues as a new leg on a new stream. `RunError` (Agno yields it instead of raising): `fail`. Cancelled: `fail`, or `end` with `close_on_cancel="end"`. A team member's or a workflow step's error does not fail the stream when the root run completes.
- **Save before the close.** With a `db`, Agno has stored the run when its ending event arrives. Without one, pass `before_close=save` (called with the `RunSummary`, awaited in `apublish`, before the close line); the root run's ending frame is then held back until it returns, and if it raises the page gets a masked error event and `fail`.
- **Errors are masked** as `An error occurred.`, in nested runs too. `expose_errors=True` publishes the real text; do not set it without a reason.
- **Trim what the page does not read.** Native frames are a few hundred bytes each and a stream holds 10 MiB by default: `exclude=("ModelRequestStarted", "ModelRequestCompleted", ...)` drops events the page ignores (they still decide the close line). Events over the frame limit are shrunk, and what was removed is listed in `iq_truncated`.
- **Publishing never breaks the run.** Dropped frames go to `on_dropped` (point it at the application's logger); a publisher that gives up stops the encoding while the run is read to its end and stored.
- **An `async def` tool that blocks the event loop** starves the asyncio writer's keepalives: pass a synchronous `Publisher` to `apublish()` instead.
- `event_names=True` names native frames after their Agno event, for a page that listens by name.

## 3. Resume and cancel

Shape these like the application's routes, behind the same authorization, and record `session → stream id, run id` when a run starts (the stream id is also stored in the run's metadata as `iq_stream_id`):

- **Resume:** `iq.ticket(stream_id)` for the session's run in flight, or an empty answer such as `204`. The AgentOS interface has no such route: add one beside it if the page needs it.
- **Cancel:** `handle.task.cancel()` for a run started by `start_run()` in this process, or `agent.cancel_run(run_id)` (Agno's cancellation manager; Redis across processes). The AgentOS interface's `/cancel` route does this for the runs it publishes.
- **After the close:** a page that gets `gone` loads the run with `agent.aget_run_output(run_id, session_id)` behind a route of the application, or AgentOS's `GET /agents/{agent_id}/runs/{run_id}`.

## 4. Keep the run alive

`start_run()` and the AgentOS interface keep their tasks themselves (`running()` lists them). Code that calls `apublish()` keeps a reference to its task; sync code runs `publish()` in a thread or a job queue worker the application owns. Call `iq.reserve(stream_id)` in the route when the run may start more than 30 seconds after the ticket. Tools run in silence; the core's keepalives hold the connection, so never publish heartbeats.

## 5. The page

- **`"agno"`**: iterate `frames(ticket.url, { parse: JSON.parse })` and switch on each object's `event` member (`RunContent`, `ToolCallStarted`, `ToolCallCompleted`, `RunCompleted`, `RunPaused`, `RunError`...), as Agent UI's stream handler does. `frames()` ends on `end` and errors on `fail`, `gone` and a refusal.
- **`"ag-ui"`**: `new StreamAgent({ start: (input) => postToStartRoute(input) })` from `@iq-stream/iq-stream/ag-ui`, posting the `RunAgentInput` to `/iq/agui` or to the application's own route; CopilotKit takes it like an `HttpAgent`.

On `gone`, the page loads the run from the backend.

## 6. Test

`publish()` takes `RecordingPublisher` from `iq_stream.testing` in place of a real publisher, and `apublish()` takes `AsyncRecordingPublisher`; assert on `data` (JSON events) and `outcome`. Run the agent on a fake model so the test needs no network. By hand: reload mid-answer, cancel a run, confirm a paused tool, and open a finished session.

## Checklist

- Runs stream with `stream=True, stream_events=True`, through `start_run`, `publish` / `apublish`, or the AgentOS interface.
- The start route answers with a new ticket at once; the wrapper is iterated to its end or closed.
- The answer is stored before the close: a `db` on the entity, or `before_close`.
- The protocol matches the page: `"agno"` with `frames()`, `"ag-ui"` with `StreamAgent`.
- A paused run continues with `continue_run` on a new stream.
- Resume and cancel routes exist when the page needs them, behind the application's authorization; cancellation reaches the process running the agent.
- Error text is masked; noisy events are excluded.
