---
name: iq-stream-haystack-integration
description: Wires iq-stream-haystack into a Python application built with Haystack 3 (an Agent, or a Pipeline with chat generators, served by Hayhooks, FastAPI or anything else), so that a run is published to an IQ-Stream server and the browser reads it over Server-Sent Events, keeps it when the connection drops and resumes it after a reload. Covers the IQStream block and its streaming callbacks, callbacks for serialized pipelines, start_stream for Hayhooks and other servers, choosing AG-UI events, AI SDK UI message chunks or Haystack's own chunks, saving the answer before the close, tool confirmation by a human on the same stream, cancellation, and the page. Use when the user asks to add IQ-Stream, or resumable or background streaming of an agent's or pipeline's answer, to a Haystack or Hayhooks application.
---

# Integrating IQ-Stream with Haystack

`iq-stream-haystack` (import `haystack_integrations.iq_stream`) gives Haystack a streaming callback. `IQStream` is a context manager around the run: entering it opens the publisher and sends the protocol's start event, its `callback` turns every `StreamingChunk` into frames, and leaving it sends the final event and closes the stream with `end`, or `fail` when the block raised. Frames are AG-UI events by default, or AI SDK UI message chunks, or Haystack's own chunks.

This skill covers what the adapter adds. Configuring `IQClient`, minting tickets, keeping a run alive and the readers in the page belong to the core package: when the `iq-stream-integration` skill is available, read it too. This skill does not prescribe where the code goes: follow the application's conventions for routing, configuration, authentication, background work and file layout, and treat the snippets as the shape of each call.

The README of the installed version is the reference for anything not covered here (the event mapping, converters of your own); the repository also has a Hayhooks pipeline wrapper:

```sh
python -c "import importlib.metadata as m; print(m.metadata('iq-stream-haystack')['Description'])"
```

Online: https://github.com/iq-stream/iq-stream-python/tree/main/packages/iq-stream-haystack (example: `examples/hayhooks/weather_agent/pipeline_wrapper.py`)

## The flow

1. The page posts the user's message to a route of the backend (a Hayhooks wrapper's `run_api_async`, a FastAPI route...).
2. The route creates the stream id, starts the run in the background, and answers with the ticket at once.
3. The run executes inside an `IQStream` block whose callback is the run's `streaming_callback`; the answer is saved inside the block; leaving it closes the stream.
4. The page reads the stream; after the close it loads the saved messages from the backend.

## Before writing code

Read the application first; ask the user only what the code does not answer.

- **What runs?** An `Agent`, or a `Pipeline` whose chat generators or agent take a `streaming_callback`. Is the pipeline built in code, or loaded from YAML?
- **How is it served?** Hayhooks (a `PipelineWrapper` with `run_api` / `run_api_async`): `start_stream` returns the ticket from the wrapper. Another server or a worker: an `IQStream` block in the application's background work.
- **Sync or async?** `agent.run()` takes `stream.callback`. `agent.run_async()` takes `stream.acallback` only when every chat generator the callback reaches has `run_async` (see below); `stream.callback` works in every case.
- **What does the page render with?** This picks the protocol.
- **Where are conversations stored?** The answer is saved inside the block; the page loads it after the close (`ChatMessage.to_dict()` serializes messages).
- **Does a tool need a human's confirmation** (`ConfirmationHook`)? The request is published on the same stream, which stays open while the strategy waits.

## Choose the protocol

| `protocol` | A frame is | The page reads it with |
| --- | --- | --- |
| `"ag-ui"` (default) | an unnamed AG-UI event | `StreamAgent` from `@iq-stream/iq-stream/ag-ui` (CopilotKit, any AG-UI client) |
| `"ai-sdk"` | an AI SDK UI message chunk; the whole run is one assistant message | `useChat` with `chatTransport` from `@iq-stream/iq-stream/ai-sdk` |
| `"haystack"` | `{"type": "chunk", ...}` between `{"type": "start"}` and `finish`, `error` or `cancelled` | `frames(url, { parse: JSON.parse })` from `@iq-stream/iq-stream/client` |

## 1. Install

Add `iq-stream-haystack` with the application's package manager (it brings `iq-stream` and `ag-ui-protocol`), or `iq-stream-haystack[hayhooks]` for a Hayhooks release it was tested with. It needs `haystack-ai` 3.x. Configure one `IQClient` per process as the core skill describes (`IQ_STREAM_URL`, `IQ_STREAM_PUBLIC_URL`, `IQ_STREAM_APP_KEY`, `IQ_STREAM_APP_SECRET`).

## 2. Publish the run

**Around the run**, where the agent executes:

```python
from haystack_integrations.iq_stream import IQStream

# the route: makes the stream id, opens nothing
stream = IQStream(iq)
run_in_background(answer, chat_id, stream.stream_id)      # the application's executor or queue
return stream.ticket().to_dict()                          # streamId, token, url, expiresAt

# the worker
def answer(chat_id: str, stream_id: str) -> None:
    with IQStream(iq, stream_id, thread_id=chat_id) as stream:      # the request to the server opens now
        result = agent.run(load_messages(chat_id), streaming_callback=stream.callback)
        save_messages(chat_id, result["messages"])                  # before the close line
```

In asyncio, `async with IQStream(...) as stream:` around `await agent.run_async(..., streaming_callback=stream.callback)`. A pipeline takes the callback in its component's inputs: `pipe.run({"agent": {"messages": ..., "streaming_callback": stream.callback}})`.

**A pipeline loaded from YAML** is built with the module-level `iq_streaming_callback` (or `iq_streaming_callback_async`) as its components' `streaming_callback`; it publishes to the `IQStream` whose block is active in the calling thread or task, does nothing outside one, and loads without `allowed_modules`.

**From Hayhooks, or any route on a running loop**, `start_stream` starts the agent or pipeline in a task and returns the ticket at once:

```python
from haystack_integrations.iq_stream.hayhooks import start_stream

async def run_api_async(self, question: str, thread_id: str | None = None, run_id: str | None = None) -> dict:
    run_args = {"messages": [ChatMessage.from_user(question)]}     # for a pipeline: its data in nested form
    return await start_stream(iq, self.agent, run_args, before_close=save, thread_id=thread_id, run_id=run_id)
```

`before_close(stream_id, result)`, sync or async, runs inside the stream's block before the close line: it is where the answer is saved. Other keyword arguments go to `IQStream` (`protocol`, `close_on_cancel`...). Hayhooks wraps what `run_api_async` returns in `{"result": ...}`, so the page reads the ticket there. `start_stream_sync` does the same from `run_api`, in a thread. The run belongs to the serving process and ends with it.

What to respect:

- **Save inside the block** (or in `before_close`). A tab that arrives after the close receives `gone` and loads the messages from the application.
- **`acallback` only when it is safe.** Haystack runs a generator without `run_async` in a thread and then refuses a coroutine callback, which fails the run. Pass `acallback` only when the agent's generator, the generators a `FallbackChatGenerator` wraps, and those of sub-agents reached through `tool_streaming_callback_passthrough` all have `run_async`; otherwise `callback`, which never blocks (Haystack's warning about a sync callback does not apply to it). `start_stream` chooses for you.
- **The publisher is synchronous.** Haystack calls back from worker threads, so `IQStream` takes an `IQClient` (or a sync `PublisherLike`) and refuses an asyncio publisher; its async block closes off the event loop.
- **Close lines.** Completed: `RUN_FINISHED` / `finish`, then `end`. Raised (a tool with `raise_on_tool_invocation_failure=True`, the save): `RUN_ERROR` / `error`, then `fail`, and the exception goes on. Cancelled task: `RUN_FINISHED` with the `cancelled` outcome / `abort`, then `fail` (`close_on_cancel="end"` to keep it). A run that stopped at `max_agent_steps`, `length` or `content_filter` returned, so it ends with `end`: raise in the block when the application wants `fail`.
- **Errors are masked** as `An error occurred.` unless `expose_errors=True`.
- **Tool results** over `max_tool_result_bytes` (32 KiB) are cut with a marker; `include_tool_results=False` publishes a placeholder instead, for tools whose output must not reach the browser.
- **Publishing never breaks the run.** The callback catches everything; skipped frames and a publisher that gave up go to `on_dropped` (point it at the application's logger), and `stream.failed` / `stream.error` say what happened. With `IQClient(on_error="raise")`, leaving the block raises the publisher's error after the save.
- **Frames of the application's own**: `stream.custom(name, value)` (an AG-UI `CUSTOM`, a `data-<name>` part, or a Haystack custom frame) and `stream.emit(payload)`, in order with the run's; both return whether the frame was queued and never raise.
- Sub-agents publish valid but flat, interleaved events: the page cannot tell which sub-agent wrote a message.

### Tool confirmation by a human

A `ConfirmationHook` strategy gets the stream through `hook_context={"stream": stream}` in `agent.run(...)`, publishes its request with `stream.custom("tool_confirmation", {...})` (retrying without the arguments if it returns `False`), and blocks until the application's endpoint receives the answer. The stream stays open on keepalives and the run goes on in it. A rejected tool call gets no result frame; publish the rejection with `custom()` if the page shows it.

## 3. Resume and stop

Shape these like the application's routes, behind the same authorization, and record `conversation → stream id` while a run is in flight:

- **Resume:** `iq.ticket(stream_id)` for the run in flight, or an empty answer such as `204`.
- **Stop:** cancel the asyncio task that holds the `async with IQStream(...)` block. `start_stream` keeps its tasks to itself, so a page that needs stop runs the block in a task the application keeps.
- **After the close:** a route that returns the saved messages.

## 4. Keep the run alive

As in the core skill: the block runs in a thread, a referenced task or a job queue worker that lives until the block exits. Call `iq.reserve(stream_id)` in the route when the job may start more than 30 seconds after the ticket. A stream holds 10 MiB and one hour by default; an agent with a high `max_agent_steps` can exceed both, after which the run goes on unpublished and the page loads the result.

## 5. The page

- **AG-UI**: `new StreamAgent({ threadId, start: async ({ threadId, runId, messages }) => postToStartRoute(...) })` from `@iq-stream/iq-stream/ag-ui`, posting the client's `threadId` and `runId` so that the events carry them, and returning the ticket (`.result` behind Hayhooks).
- **AI SDK**: `chatTransport({ start, resume, stop })` from `@iq-stream/iq-stream/ai-sdk` with `useChat`. A failed run ends with an `error` chunk, a cancelled one with `abort`.
- **Haystack**: `frames(ticket.url, { parse: JSON.parse })`, switching on `type`.

On `gone`, the page loads the saved messages from the backend.

## 6. Test

`IQStream` takes a `RecordingPublisher` from `iq_stream.testing` in place of the client; run the agent on `MockChatGenerator` so the test needs no network:

```python
publisher = RecordingPublisher()
with IQStream(publisher) as stream:
    agent.run(messages, streaming_callback=stream.callback)
assert publisher.outcome == "end"
```

By hand: reload mid-answer, confirm a tool, stop a run, and open a finished conversation.

## Checklist

- The run's `streaming_callback` is the stream's `callback` (or `acallback` where safe, or `iq_streaming_callback` in serialized pipelines), inside an `IQStream` block.
- The start route answers with a new ticket at once; the block runs in background work that lives until it exits.
- The answer is saved inside the block or in `before_close`.
- The protocol matches the page: AG-UI with `StreamAgent`, AI SDK with `chatTransport`, Haystack chunks with `frames()`.
- Resume and stop routes exist when the page needs them, behind the application's authorization.
- Error text stays masked; sensitive tool output is cut or omitted.
