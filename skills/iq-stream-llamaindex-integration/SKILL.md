---
name: iq-stream-llamaindex-integration
description: Wires iq-stream-llamaindex into a Python application built with LlamaIndex (a FunctionAgent, ReActAgent, multi-agent AgentWorkflow, or any Workflow), so that a run is published to an IQ-Stream server and the browser reads it over Server-Sent Events, keeps it when the connection drops and resumes it after a reload. Covers publish() and published() over the handler that run() returns, AG-UI or LlamaIndex's own events, saving the answer in before_close, human-input requests answered on the same stream, cancellation, the start, resume and stop routes, and the page. Use when the user asks to add IQ-Stream, or resumable or background streaming of an agent's or workflow's output, to a LlamaIndex application.
---

# Integrating IQ-Stream with LlamaIndex

`iq-stream-llamaindex` (import `iq_stream_llamaindex`) is one coroutine, `publish(handler, publisher)`, over the handler that `agent.run(...)` or `workflow.run(...)` returns. It reads `handler.stream_events()`, turns each event into frames as it arrives, awaits the run's result, lets the application save it, and only then sends the terminal frames and the close line. `published()` does the same and hands each event on to the application's code.

This skill covers what the adapter adds. Configuring `IQClient`, minting tickets, keeping a run alive and the readers in the page belong to the core package: when the `iq-stream-integration` skill is available, read it too. This skill does not prescribe where the code goes: follow the application's conventions for routing, configuration, authentication, background work and file layout, and treat the snippets as the shape of each call.

The README of the installed version is the reference for anything not covered here (the event mapping, encoders of your own); the repository also has a FastAPI example with answer and cancel routes:

```sh
python -c "import importlib.metadata as m; print(m.metadata('iq-stream-llamaindex')['Description'])"
```

Online: https://github.com/iq-stream/iq-stream-python/tree/main/packages/iq-stream-llamaindex (example: `examples/fastapi_agui/app.py`)

## The flow

1. The page posts the user's message to a route of the backend.
2. The route mints a ticket, calls `agent.run(...)`, starts `publish(handler, iq.apublisher(stream_id), ...)` in a task, and answers with the ticket at once.
3. The adapter publishes each event while the run goes on; when it ends, `before_close` saves the answer, then the terminal frames and the close line go out.
4. The page reads the stream. After a reload it asks for a ticket for the run in flight; after the close it loads the saved answer.

## Before writing code

Read the application first; ask the user only what the code does not answer.

- **What runs, and how is it awaited today?** Find the `run()` call and the code that awaits the handler or reads `stream_events()`. The adapter must be the only reader of that stream: code that also reads events moves to `published()` or `on_event`. A handler already read by LlamaIndex's AG-UI router or `WorkflowServer` is out of scope.
- **Where does it run?** LlamaIndex has no synchronous API: an ASGI app runs `publish()` in a task; a sync app or a queue worker wraps it in `asyncio.run()`.
- **What does the page render with?** An AG-UI front end takes `AGUIEncoder`; a page without a chat framework, or a workflow whose events are the application's own, takes `NativeEncoder`. There is no AI SDK (`useChat`) encoder.
- **Where is the answer saved?** In `before_close`, which receives the run's outcome before the close line.
- **Does a tool wait for a human** (`ctx.wait_for_event(HumanResponseEvent, waiter_event=InputRequiredEvent(...))`)? The run, and its stream, stay open while it waits; the answer arrives through another route.

## Choose the encoder

| Encoder | A frame is | The page reads it with |
| --- | --- | --- |
| `NativeEncoder()` (default) | an event named after its LlamaIndex class (`AgentStream`, `ToolCall`, `ToolCallResult`, `AgentOutput`, `StopEvent`, the application's own events...), with JSON data | `frames(url, { events: [...] })` from `@iq-stream/iq-stream/client`, or `addEventListener` on an `EventSource` |
| `AGUIEncoder(thread_id=...)` (extra `[ag-ui]`) | an unnamed AG-UI event | `StreamAgent` from `@iq-stream/iq-stream/ag-ui` |

An encoder configured once at import is copied for each run, so one instance serves concurrent runs.

## 1. Install

Add `iq-stream-llamaindex` with the application's package manager (it brings `iq-stream` and `llama-index-workflows`), with the extras the application needs: `[agents]` for `FunctionAgent`, `ReActAgent` and `AgentWorkflow` (`llama-index-core` 0.14), `[ag-ui]` for `AGUIEncoder`. Configure one `IQClient` per process as the core skill describes (`IQ_STREAM_URL`, `IQ_STREAM_PUBLIC_URL`, `IQ_STREAM_APP_KEY`, `IQ_STREAM_APP_SECRET`).

## 2. Publish the run

```python
import asyncio
from iq_stream_llamaindex import AGUIEncoder, RunOutcome, publish

running: set[asyncio.Task[RunOutcome]] = set()        # the loop keeps tasks weakly

async def start_chat(thread_id: str, message: str) -> dict[str, str | int]:   # in a route
    ticket = iq.ticket()
    handler = agent.run(user_msg=message, run_id=ticket.stream_id)            # the stream id in LlamaIndex's logs
    task = asyncio.create_task(publish(
        handler,
        iq.apublisher(ticket.stream_id),               # its request to the server opens now
        encoder=AGUIEncoder(thread_id=thread_id),
        before_close=lambda outcome: save_answer(thread_id, outcome),   # may be async
    ))
    running.add(task)
    task.add_done_callback(running.discard)
    remember(thread_id, ticket.stream_id, handler)     # for the resume, answer and stop routes
    return ticket.to_dict()
```

`publish()` returns a `RunOutcome`: `status` (`completed`, `failed`, `timed_out`, `cancelled`), `result` (what `await handler` returned), `error`, `frames`, `published` and `publish_result`. A failed run is returned, not raised (`raise_run_errors=True` raises it after the close), since `publish()` usually runs in a task where an exception would only be logged.

Code that needs the events too reads them from `published()`:

```python
async with published(handler, iq.apublisher(stream_id), encoder=encoder, before_close=save) as events:
    async for event in events:
        ...                                            # each event after it was published
print(events.outcome.status)
```

Breaking out of that loop early does not cut the page's stream short; leaving the block with an exception stops the run and closes with `fail`. `publish(..., on_event=callback)` is the same with a callback.

What to respect:

- **Save in `before_close`.** It runs after the run's result and before the terminal frames (`StopEvent`, `RUN_FINISHED`, `RUN_ERROR`) and the close line, so a tab that arrives after the close finds the answer. If it raises, the page gets the abort frames and `fail`, and the exception goes on.
- **Close lines.** Completed: `end`. A failed step or a timeout: `RUN_ERROR` (or `WorkflowFailedEvent`, `WorkflowTimedOutEvent`) and `fail`. Cancelled with `handler.cancel_run()`, or the publishing task cancelled: `RUN_FINISHED` with the `cancelled` outcome (or `WorkflowCancelledEvent`, `RunAborted`) and `fail`, or `end` with `close_on_cancel="end"`.
- **A human-input wait keeps the same stream open.** The `InputRequiredEvent` is published (AG-UI `CUSTOM` `input_required`), the stream lives on keepalives, and the run goes on in the same stream once the application calls `handler.ctx.send_event(HumanResponseEvent(response=...))`. Keep the handler reachable by stream id for the route that receives the answer. The server's stream limits (10 MiB, one hour by default) still apply while it waits.
- **Errors are masked** as `An error occurred.`, a failing tool's included, unless the encoder has `expose_errors=True`. With `AGUIChatWorkflow`, whose own AG-UI events pass through unchanged, backend tools should catch their exceptions and return what the browser may see.
- **Large fields are cut** at `max_field_bytes` (16 KiB) for tool arguments, tool results and answers published whole; streamed text is split to fit a frame, never cut.
- **Publishing never breaks the run.** A publisher that gives up stops the encoding; the run is still read to its end, `before_close` still runs, and `outcome.published` is false.
- **The publisher is an `AsyncPublisher`** created on the running loop (`iq.apublisher(...)`), in the route or in the task.

## 3. Resume, answer and stop

Shape these like the application's routes, behind the same authorization, keeping `stream id → handler` (and `conversation → stream id`) while a run is in flight; the example app shows them. When the page proves ownership with the ticket's token, check `iq.verify("sub", token, stream_id)` first.

- **Resume:** `iq.ticket(stream_id)` for the conversation's run in flight, or an empty answer such as `204`.
- **Answer a human-input request:** `handler.ctx.send_event(HumanResponseEvent(response=...))`.
- **Stop:** `await handler.cancel_run()`. Cancelling the publishing task stops the run too.
- **After the close:** a route that returns the saved answer.

These routes reach handlers held in memory, so they must reach the process that runs the workflow.

## 4. Keep the run alive

A referenced asyncio task in an ASGI app; `asyncio.run(publish(...))` in a job queue worker, which then needs `iq.reserve(stream_id)` in the route when the job may start more than 30 seconds after the ticket. A tool that takes minutes, or a run waiting for a human, is covered by the core's keepalives: never publish heartbeats.

## 5. The page

- **AG-UI**: `new StreamAgent({ start: (input) => postToStartRoute(input) })` from `@iq-stream/iq-stream/ag-ui`; CopilotKit takes it like an `HttpAgent`. A failed run arrives as `RUN_ERROR`, a stopped one as `RUN_FINISHED` with the `cancelled` outcome, and `input_required` as a `CUSTOM` event the page answers through its route.
- **Native**: `frames(ticket.url, { events: ['AgentStream', 'ToolCall', 'ToolCallResult', 'AgentOutput', 'StopEvent', ...] })` from `@iq-stream/iq-stream/client`, listing every name the page handles, the terminal ones included; switch on `frame.event` and `JSON.parse(frame.data)`. (A `parse` option would receive the data alone and lose the name.) Pair a `ToolCallResult` with its `ToolCall` by `call_id`.

On `gone`, the page loads the saved answer from the backend.

## 6. Test

`publish()` takes an `AsyncRecordingPublisher` from `iq_stream.testing`; assert on the returned outcome and the recorder's `outcome` and `frames`. Run the agent on a fake model so the test needs no network:

```python
publisher = AsyncRecordingPublisher()
outcome = await publish(agent.run(user_msg="..."), publisher)
assert outcome.status == "completed" and publisher.outcome == "end"
```

By hand: reload mid-answer, answer a human-input request, stop a run, and open a finished conversation.

## Checklist

- `publish()` (or `published()`) is the only reader of the handler's event stream.
- The start route answers with a new ticket at once; `publish()` runs in a referenced task, or under `asyncio.run()` in a worker.
- The answer is saved in `before_close`.
- The encoder matches the page: `AGUIEncoder` with `StreamAgent`, `NativeEncoder` with named `frames()`.
- Human-input answers and stops reach the handler in the process that runs it.
- Resume, answer and stop routes are behind the application's authorization.
