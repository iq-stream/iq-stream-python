---
name: iq-stream-langchain-integration
description: Wires iq-stream-langchain into a Python application whose agent is a LangChain create_agent agent or a compiled LangGraph graph, so that the run is published to an IQ-Stream server and the browser reads it over Server-Sent Events, keeps it when the connection drops and resumes it after a reload. Covers choosing the wire format (LangGraph stream parts for useStream or for useChat through @ai-sdk/langchain, or AG-UI events through ag-ui-langgraph), publish_run and relay in sync and async code, saving the answer before the close, interrupts for human approval, cancellation, the start, resume and stop routes, and the page. Use when the user asks to add IQ-Stream, or resumable or background streaming of an agent's answer, to a Python LangChain or LangGraph application.
---

# Integrating IQ-Stream with LangChain and LangGraph (Python)

`iq-stream-langchain` (import `iq_stream_langchain`) wraps the iterator of `graph.stream()` / `graph.astream()`, which carries everything a run emits (tokens, tool calls and results, node updates, custom events, sub-graphs, interrupts), and publishes each part through a publisher of the core package `iq-stream`. It is not a callback handler and not middleware: nothing in the agent changes, and a slow or broken publisher cannot delay or fail the run. A `create_agent` agent is a compiled graph, so everything here applies to both.

This skill covers what the adapter adds. Configuring `IQClient`, minting tickets, keeping a run alive and the readers in the page belong to the core package: when the `iq-stream-integration` skill is available, read it too. This skill does not prescribe where the code goes: follow the application's conventions for routing, configuration, authentication, background work and file layout, and treat the snippets as the shape of each call.

The README of the installed version is the reference for anything not covered here, the browser-side helper functions included:

```sh
python -c "import importlib.metadata as m; print(m.metadata('iq-stream-langchain')['Description'])"
```

Online: https://github.com/iq-stream/iq-stream-python/tree/main/packages/iq-stream-langchain

## The flow

1. The page posts the user's message (or the answer to an interrupt) to a route of the backend.
2. The route mints a ticket, opens a publisher, starts the run in the background with the adapter, and answers the page with the ticket at once.
3. The adapter publishes each stream part as one frame while the run goes on; the application saves the answer; the publisher's block closes the stream with `end`, or `fail`.
4. The page reads the stream. After a reload it asks the backend for a ticket for the thread's run in flight; after the close it loads the thread from the backend.

## Before writing code

Read the application first; ask the user only what the code does not answer.

- **Where is the agent invoked, and how?** Find the agent or compiled graph and the call that runs it. `invoke()` / `ainvoke()` publish nothing: the call becomes `publish_run()` (or `relay()` where the code reads the parts itself). Graphs served by LangGraph Server or LangGraph Platform are out of scope, since that server streams them itself: tell the user.
- **Is there a checkpointer, and what is the `thread_id`?** With a checkpointer the thread is saved when the stream of parts ends, before the close line, and the page reloads history from it. Without one the application saves the answer itself.
- **What does the page render with?** This picks the format below.
- **Sync or async, and where does the run execute?** A WSGI app or worker uses `publish_run` with a `Publisher`; an ASGI app uses `apublish_run` in a task with an `AsyncPublisher`.
- **Does the agent pause for a human** (`interrupt()`, `HumanInTheLoopMiddleware`)? The answer to an interrupt is a new run on a new stream.
- **Which Python version?** On 3.10, an async run of an agent whose nodes call the model without passing their config, as `create_agent`'s do, streams whole messages instead of tokens, and an async `HumanInTheLoopMiddleware` fails in LangGraph itself. Sync runs, and 3.11 or later, are unaffected.

## Choose the format

| The page renders with | Frames | Backend entry point |
| --- | --- | --- |
| `useChat` of the AI SDK | LangGraph stream parts, converted in the page by `toUIMessageStream` of `@ai-sdk/langchain` | `publish_run` / `apublish_run` |
| `useStream` of `@langchain/langgraph-sdk/react` | LangGraph stream parts, read through a custom `transport` | `publish_run` / `apublish_run` |
| An AG-UI front end (CopilotKit, `StreamAgent`) | AG-UI events, from `ag_ui_langgraph.LangGraphAgent` | `iq_stream_langchain.agui.arelay_agui`, extra `[ag-ui]` |
| Its own rendering | LangGraph stream parts, `{"type", "ns", "data"}` | `publish_run`, or `relay` where the code reads parts too |

A stream part frame is `{"type": <mode>, "ns": [...], "data": ...}`, as LangGraph Server sends them. `@iq-stream/iq-stream` ships no bridge for this format: the README has the few JavaScript functions (`langGraphParts`, `useStreamEvents`, `uiMessageChunks`) that the page copies to feed `useStream` or `chatTransport`. AG-UI needs no page code beyond `StreamAgent`.

## 1. Install

Add `iq-stream-langchain` with the application's package manager (it brings `iq-stream`), or `iq-stream-langchain[ag-ui]` for the AG-UI format (it brings `ag-ui-langgraph` and FastAPI). It needs `langgraph` 1.1 or later in 1.x. Configure one `IQClient` per process as the core skill describes (`IQ_STREAM_URL`, `IQ_STREAM_PUBLIC_URL`, `IQ_STREAM_APP_KEY`, `IQ_STREAM_APP_SECRET`).

## 2. Publish the run

The publisher's `with` block closes the stream; `publish_run` relays the run to its end and returns the final state, which the application saves inside the block:

```python
from iq_stream_langchain import publish_run

ticket = iq.ticket()                                         # hand ticket.to_dict() to the page
config = {"configurable": {"thread_id": thread_id}}
graph_input = {"messages": [{"role": "user", "content": message}]}
with iq.publisher(ticket.stream_id) as publisher:            # runs where the background work runs
    final = publish_run(publisher, agent, graph_input, config)
    save_answer(thread_id, final["messages"])                # before the close line
# "end" on a normal exit, "fail" if the run raised
```

In an ASGI app, the route creates `iq.apublisher(ticket.stream_id)`, starts a task that does `async with publisher: await apublish_run(publisher, agent, graph_input, config)`, keeps a reference to the task, and returns the ticket. An interrupt is answered through the same route with `graph_input = Command(resume=answer)` on the same `thread_id`, and a new ticket.

Code that already iterates `graph.stream()` keeps its loop and changes one line: `for part in relay(publisher, agent, graph_input, config):` yields every part (with `subgraphs=True, version="v2"`) after publishing it. An async loop that may leave `arelay()` early wraps it in `contextlib.aclosing()`, so that the stream is closed as a cancelled run at once.

What to respect:

- **Save inside the block.** The adapter never closes with `end` itself: the block does, after the save, so that a tab that arrives after the close finds the answer. With a checkpointer the thread is already saved when `publish_run` returns.
- **Leave `stream_mode` at its default** (`messages`, `updates`, `custom`, `tools`). `values` repeats the whole state in every part and outgrows the frame limit as the thread grows; a `relay()` loop that needs it requests it with `also_yield=("values",)`, which yields without publishing. `publish_run` returns the final state either way.
- **An interrupt ends the stream with `end`.** The last frame is an `updates` part with `__interrupt__`, and `final["__interrupt__"]` holds what the run asks. The human's answer is a new run (`Command(resume=...)`) on a new stream.
- **Errors are masked.** A failed run publishes an `error` part named after the exception type with the message `An error occurred.`, then the block closes with `fail` and the exception reaches the application's code. `expose_errors=True` publishes the real text; do not set it without a reason.
- **Cancelling the task cancels the run.** The page gets an `error` part named `Cancelled` at once and the stream closes with `fail`; `close_on_cancel="end"` is for an application that treats a stopped answer as final.
- **Oversized parts are handled.** A large message content is cut and flagged, an interrupt is never dropped, other oversized parts are skipped. Pass `on_oversize=` to report them to the application's logger.
- **Publishing never breaks the run.** A publisher that gives up stops the encoding while the run is read to its end and saved. With `IQClient(on_error="raise")` its error leaves the loop like the run's own.
- **Async nodes that block the event loop** (a synchronous SDK called inside `async def`) starve an `AsyncPublisher`'s keepalives: give such a run a synchronous `Publisher` and close it with `await asyncio.to_thread(publisher.close, outcome)`.
- The stream id does not go into the graph's config; LangGraph does not need it.

### The AG-UI format

`arelay_agui` relays the events of an `ag_ui_langgraph.LangGraphAgent`, which owns the run, needs a checkpointer, and is cloned for each run so one instance serves concurrent requests:

```python
from ag_ui_langgraph import LangGraphAgent
from iq_stream_langchain.agui import arelay_agui

agui_agent = LangGraphAgent(name="assistant", graph=agent, emit_raw_events=False)  # raw events bloat the stream

async def run(publisher, run_input) -> None:                   # run_input: the RunAgentInput the route received
    async def save(finished) -> None:
        state = await agent.aget_state({"configurable": {"thread_id": finished.thread_id}})
        save_answer(finished.thread_id, state.values["messages"])

    async with publisher:
        async for _ in arelay_agui(publisher, agui_agent, run_input, before_close=save):
            pass
```

The route reads AG-UI's `RunAgentInput` as its body, starts `run()` in a task and returns the ticket. `RUN_FINISHED` is published only after `before_close` returns; if it raises, the page gets `RUN_ERROR` and the stream closes with `fail`. A `RUN_ERROR` from the agent closes the stream with `fail`, its message masked unless `expose_errors=True`.

## 3. Resume and stop

Shape these like the application's routes, behind the same authorization, and keep `thread → (stream id, task)` while a run is in flight (in memory for one process, in a shared store for several):

- **Resume:** `iq.ticket(stream_id)` for the thread's run in flight, or an empty answer such as `204`. The server replays the stream from its first frame.
- **Stop:** `task.cancel()` on the stored task, in the process that runs it. When the page proves ownership with the ticket's token, check `iq.verify("sub", token, stream_id)` first.
- **History:** what the page loads after `gone`, typically `await agent.aget_state(config)` with a checkpointer, or the application's own store.

## 4. Keep the run alive

As in the core skill: a referenced asyncio task in an ASGI app, an executor thread or a job queue worker in a WSGI app, and `iq.reserve(stream_id)` in the route when the run may start more than 30 seconds after the ticket. The run emits nothing while a tool works; the core's keepalives hold the connection, so never publish heartbeats.

## 5. The page

- **`useChat`**: `chatTransport` from `@iq-stream/iq-stream/ai-sdk` with `start`, `resume`, `stop`, and `open: (ticket, signal) => uiMessageChunks(ticket.url, { signal })` from the README's helpers; `useChat({ id: threadId, transport, resume: true })`. Install `ai`, `@ai-sdk/react` and `@ai-sdk/langchain`. A cancelled run reaches the chat as an `abort` chunk, a failed one as `error`.
- **`useStream`**: a `transport` whose `stream()` posts to the start route and returns `useStreamEvents(langGraphParts(ticket.url, { signal }))`. Interrupts reach `thread.interrupt`; `thread.submit(undefined, { command: { resume } })` answers them through the same route.
- **AG-UI**: `new StreamAgent({ start: (input) => postToStartRoute(input) })` from `@iq-stream/iq-stream/ag-ui`.
- **Own rendering**: `frames(ticket.url, { parse: JSON.parse })` from `@iq-stream/iq-stream/client`, switching on `part.type`.

On `gone`, the page loads the thread from the history route.

## 6. Test

`publish_run` and `relay` take `RecordingPublisher` from `iq_stream.testing` in place of a real publisher (`AsyncRecordingPublisher` for the async forms); assert on its `data` (JSON stream parts) and `outcome`. Run the agent on a fake chat model so the test needs no network. By hand: reload mid-answer, stop an answer, answer an interrupt, and open a finished thread.

## Checklist

- The agent runs through `publish_run` / `apublish_run` (or `relay`), never `invoke()`, on a `thread_id`.
- The start route answers with a new ticket at once; the run lives in a referenced task, a thread or a worker.
- The answer is saved inside the publisher's block (or in `before_close` for AG-UI).
- `stream_mode` stays at its default; `emit_raw_events=False` on the AG-UI path.
- An interrupt's answer starts a new run with a new ticket.
- Cancel goes through the task; resume and stop routes are behind the application's authorization.
- The page has the README's helpers for the stream-part format, or `StreamAgent` for AG-UI, and loads history on `gone`.
