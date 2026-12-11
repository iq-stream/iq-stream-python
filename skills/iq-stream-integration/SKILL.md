---
name: iq-stream-integration
description: Wires the iq-stream Python package into a Python backend so that an AI agent's answer travels to the browser through an IQ-Stream server over Server-Sent Events, keeps running when the browser disconnects, and resumes after a reload. Covers configuring IQClient, minting the browser's ticket, publishing the agent's output with a Publisher or AsyncPublisher, keeping the run alive (threads, asyncio tasks, job queues), the resume and stop routes, and reading the stream in the page. Use when the user asks to add or set up IQ-Stream in a Python application, or to make an agent's streamed answer resumable or independent of the browser connection, and the agent is built with anything other than LangChain/LangGraph, Agno, CrewAI, LlamaIndex or Haystack (an OpenAI or Anthropic SDK loop, PydanticAI, the OpenAI Agents SDK, a hand-written loop...). For those five, use the matching iq-stream-<framework>-integration skill, which builds on this one.
---

# Integrating IQ-Stream in a Python application

IQ-Stream relays an agent's answer from the application's backend to the browsers waiting for it. The backend runs the agent and sends each piece of the answer to the IQ-Stream server; the browser subscribes to the stream with a short-lived token. The run never depends on the browser's connection staying open.

The `iq-stream` package (import `iq_stream`) is the backend half: it mints the tickets browsers subscribe with, and publishes the answer as it is generated. The browser half is the npm package `@iq-stream/iq-stream`.

This skill teaches the moving parts and the rules that keep them correct. **It does not prescribe where the code goes**: the application decides that. Follow its conventions for configuration, routing, authentication, background work, error handling and file layout, and treat every snippet below as the shape of a call, not as code to paste.

## The flow

1. The page sends the user's message to a route of the backend.
2. That route mints a **ticket** for a new stream (`stream_id`, `token`, `url`, `expires_at`), makes sure a **publisher** for that stream id is about to exist, starts the agent without waiting for it, and answers the page with the ticket.
3. Each piece of the agent's output becomes one **frame** that the publisher sends to the IQ-Stream server. When the run is over, the publisher sends the **close line**: `end` or `fail`.
4. The page subscribes to `ticket.url` and receives the frames as they arrive. After a reload it asks the backend for a new ticket for the run in flight and receives the stream again from its first frame. A tab that arrives after the stream closed is told so (`gone`) and loads the saved answer from the application.

## Before writing code

Read the application first. Ask the user only what the code does not answer.

- **How is the agent built?** Each of these has an adapter package and a skill of its own, which builds on this one:

  | Agent framework | Package | Skill |
  | --- | --- | --- |
  | LangChain `create_agent`, LangGraph graphs | `iq-stream-langchain` | `iq-stream-langchain-integration` |
  | Agno agents, teams, workflows, AgentOS | `iq-stream-agno` | `iq-stream-agno-integration` |
  | CrewAI crews, flows, agents | `iq-stream-crewai` | `iq-stream-crewai-integration` |
  | LlamaIndex workflows and agents | `iq-stream-llamaindex` | `iq-stream-llamaindex-integration` |
  | Haystack agents and pipelines, Hayhooks | `iq-stream-haystack` | `iq-stream-haystack-integration` |

  Use the adapter even when its skill is not installed, and read its README. Anything else (a model provider's SDK, PydanticAI, the OpenAI Agents SDK, a hand-written loop): this skill alone.
- **What serves HTTP, and is it sync or async?** WSGI (Django, Flask) or ASGI (FastAPI, Starlette, Django async views, Litestar). This picks `Publisher` or `AsyncPublisher` and how the run is started.
- **Where does the run execute?** In the web process (a thread or an asyncio task), in a job queue worker (Celery, RQ, Dramatiq, arq, Django-Q...), or in serverless functions. The publisher must live in the process that runs the agent, for as long as the run.
- **How does the agent expose its output?** An iterator or async iterator, a callback, an event listener, or only a final result. Only output the application can see while it is produced can be published.
- **How does the page render the answer?** `useChat` of the Vercel AI SDK, an AG-UI front end such as CopilotKit, or rendering of its own. This decides what a frame contains.
- **How are users authenticated, and where are conversations stored?** The ticket route sits behind the application's authorization, and the finished answer must be saved where the page can load it.
- **Is there an endpoint that already streams the answer as its HTTP response** (`StreamingResponse`, `StreamingHttpResponse`, an SSE or WebSocket endpoint)? That endpoint is usually what changes: it answers with a ticket instead, and the agent's output goes to the publisher.

The README of the installed version is the reference for any detail that is not here. It ships in the package metadata:

```sh
python -c "import importlib.metadata as m; print(m.metadata('iq-stream')['Description'])"
```

Online: https://github.com/iq-stream/iq-stream-python/tree/main/packages/iq-stream. The browser side: https://www.npmjs.com/package/@iq-stream/iq-stream

## 1. Install and configure

Add `iq-stream` with the application's package manager (pip and a requirements file, uv, Poetry, PDM...). Python 3.10 to 3.13; its one dependency is `httpx`.

`IQClient()` without arguments reads four settings from the environment:

| Variable | Meaning |
| --- | --- |
| `IQ_STREAM_URL` | How the backend reaches the IQ-Stream server. |
| `IQ_STREAM_PUBLIC_URL` | How browsers reach it, when that differs (an internal address for the backend, a public `https` one for browsers). Defaults to `IQ_STREAM_URL`. |
| `IQ_STREAM_APP_KEY` | The application's key on the IQ-Stream server. |
| `IQ_STREAM_APP_SECRET` | The application's secret. Backend only. |

Declare them wherever the application declares its configuration (`.env.example`, Django settings, a pydantic-settings class, deployment manifests), without real values in committed files. The values come from the IQ-Stream server the user runs: ask for them, never invent them. When the application has a settings layer, pass them from it instead:

```python
from iq_stream import IQClient

iq = IQClient(url=settings.IQ_STREAM_URL, public_url=settings.IQ_STREAM_PUBLIC_URL,
              app_key=settings.IQ_STREAM_APP_KEY, app_secret=settings.IQ_STREAM_APP_SECRET)
```

- **One client per process**, created where the application keeps its shared services (a module, a dependency provider, the app factory). It holds no connection and no thread until a publisher needs one, so creating it before a pre-fork server or worker pool forks is safe.
- The constructor raises `IQError` when a setting is missing or invalid. If modules are imported where the environment is not set (management commands, test collection, build steps), create the client on first use instead of at import.
- Point `error_handler=` at the application's logger or error reporting; without it a publishing failure is logged once as a warning on the `iq_stream` logger.
- **The secret stays on the backend.** It is never rendered into a page, sent to the browser, or put under a public environment prefix. The client never writes it, nor a token, into its `repr`, errors or logs; keep it that way in the application's own logging.

## 2. Mint the ticket

In the route that receives the user's message, after the application's own authentication and validation:

```python
ticket = iq.ticket()                  # a new stream id; ticket.stream_id, .token, .url, .expires_at
start_run(ticket.stream_id, message)  # the application's way of running work in the background: step 4
return ticket.to_dict()               # {"streamId", "token", "url", "expiresAt"}: what the browser client reads
```

- **One new stream id per answer.** `iq.ticket()` without a stream id makes one. A regenerated answer or the next message gets a new ticket; never reuse an id, and never derive one from user input.
- **A ticket is permission to read that answer.** Hand it only to a user who may read it, put every route that hands out tickets behind the conversation's authorization, and do not log tickets or their URLs.
- **The run gets the stream id, not the ticket.** The token is the browser's.
- **A subscriber waits about 30 seconds for a publisher to appear.** When the run may start later than that (a queued job), call `iq.reserve(stream_id)` in the route (`await iq.areserve(...)` in async code); the stream then waits its idle timeout, two minutes by default.
- **The token expires.** `iq.ticket(stream_id, ttl=...)` mints it for `ttl` seconds, an hour by default and at most the server's maximum. A page that reads for longer gets a fresh ticket from the resume route (step 5).
- The ticket travels to the page however the application passes data: a JSON response, a template context, a prop of an Inertia or HTMX response, a message on an existing socket.

Another order works too: the page asks for a ticket, subscribes, then asks the backend to start the run with the stream id and token it holds. The backend then checks them with `iq.verify("sub", token, stream_id)` before it publishes, so that the id provably came from this backend.

## 3. Publish the agent's output

The page's reader decides what a frame contains:

| The page reads with | The backend publishes, one per frame |
| --- | --- |
| `useChat` of the Vercel AI SDK, through `chatTransport` | AI SDK UI message chunks as JSON (`{"type": "text-delta", ...}`), from `start` to `finish`. No `[DONE]` frame. |
| An AG-UI front end (CopilotKit, `@ag-ui/client`), through `StreamAgent` | AG-UI events as camelCase JSON, as `event.model_dump_json(by_alias=True, exclude_none=True)` writes an `ag_ui.core` event, from `RUN_STARTED` to `RUN_FINISHED` or `RUN_ERROR`. |
| Its own rendering | Whatever the application defines; small, stable JSON objects are the usual choice. Map the framework's objects to that shape instead of forwarding them blindly. |

The publisher's context manager closes the stream: `end` on a normal exit, `fail` when the block raises, is cancelled or interrupted. Synchronous code:

```python
import json

def run_and_publish(stream_id: str, message: str) -> None:
    with iq.publisher(stream_id) as publisher:       # the request to the server opens now
        for event in run_agent(message):             # the framework's stream, whatever its shape
            publisher.send(json.dumps(to_frame(event)))   # queues one frame; never blocks
        save_answer(...)                             # before the close line
    # closed with "end", or "fail" if the block raised
```

asyncio, where the route starts the run in a task and answers at once:

```python
import asyncio
import json

running: set[asyncio.Task[None]] = set()           # the loop keeps tasks weakly

async def chat(message: str) -> dict[str, str | int]:
    ticket = iq.ticket()
    publisher = iq.apublisher(ticket.stream_id)      # on the running loop; its request opens now
    task = asyncio.create_task(publish(publisher, message))
    running.add(task)
    task.add_done_callback(running.discard)
    return ticket.to_dict()

async def publish(publisher, message: str) -> None:
    async with publisher:                            # "end"; "fail" on an exception or a cancellation
        async for event in arun_agent(message):
            publisher.send(json.dumps(to_frame(event)))   # not awaited: it only queues
        await save_answer(...)
```

What to respect:

- **Close exactly once, with the right outcome.** `end` when the answer finished, `fail` when it did not, a cancelled run included: a second tab must not take a partial answer for a finished one. The first outcome wins, so `publisher.close("fail")` inside the block overrides the block's `end`.
- **Choose the outcome from what the run did**, not only from whether the loop raised. Many frameworks report a failure as an event and then end normally; watch for it and raise, or close with `fail`.
- **The protocol's final event is a frame.** Send `finish`, `RUN_FINISHED`, `RUN_ERROR` or the `abort` chunk before the close line: it is what tells the page why the stream ended.
- **Save the answer before the close.** Inside the block, after the run. A tab that arrives after the close receives `gone` and loads the answer from the application, so it must already be there.
- **Publishing never breaks the run.** By default a publisher that gives up (server unreachable, stream refused or too large) reports once, goes inert, and `send()` returns `False`. Keep running the agent and saving its answer; skip the encoding when `publisher.alive` is false. `IQClient(on_error="raise")` makes the next `send()` or `close()` raise instead, for an application that wants that.
- **Mind the frame limit.** One frame is at most 65,536 bytes as the server measures it (`publisher.max_frame_bytes`; `publisher.frame_size(data)` measures one). `send()` raises `FrameTooLarge` (with `size` and `limit`) at once, and raised inside the block it would fail the stream: split long text deltas, cut or replace a large tool result with a placeholder the page loads from the application. A stream holds at most 10 MiB and lasts at most one hour, unless the server sets other limits.
- **Do not send heartbeats.** While a tool runs and nothing is sent, the publisher writes keepalives by itself.
- **Prefer unnamed frames.** `send(data, event="name")` makes a named SSE event, which the page receives only if its reader listens for that name.
- **Error text reaches the browser.** Publish a generic message ("An error occurred."); keep exception text, stack traces, paths and provider errors in the server's logs.
- **Threads.** `Publisher.send()` may be called from any thread; `AsyncPublisher.send()` only from its loop's thread. A framework that calls back from worker threads takes the synchronous `Publisher`, even in async code.
- **Callback-style frameworks**: open the publisher before the run, `send()` from the callback (which must never raise into the framework), and close after the run returns.
- **A short answer is not lost**: the close line is held back until the stream is three seconds old (`min_open`), so a browser that subscribes just after still receives it.

## 4. Keep the run alive

The route answers before the run ends, so something must keep the process working until the close line is sent:

- **ASGI app**: an `asyncio` task created in the route, with a strong reference kept (the `running` set above), and the `AsyncPublisher` created in the route on the running loop. If the agent's async code blocks the event loop (a synchronous SDK called inside `async def`), it starves the asyncio writer's keepalives: give that run a synchronous `Publisher`, whose writer is a thread, and close it with `await asyncio.to_thread(publisher.close, outcome)`, since its `close()` waits for the server.
- **WSGI app**: run the agent in a thread the application owns (a module-level `ThreadPoolExecutor`) with a synchronous `Publisher`. Workers that the server recycles or kills on a timeout kill the run with them; long runs belong in a job queue.
- **Job queue**: the route mints the ticket, calls `iq.reserve(stream_id)` when the job may wait more than 30 seconds, and enqueues the job with the stream id; the worker opens `iq.publisher(stream_id)` around the run. The job's failure handler, which never had the publisher, ends the stream with `iq.close_stream(stream_id)` (`fail` by default) so that subscribers hear of it at once.
- **Serverless functions**: the process may be frozen once the response is sent. Run the agent inside the invocation and answer only when it is done, or hand the run to a queue.
- **Process exit**: the synchronous publisher's writer is a daemon thread; close publishers (or leave their `with` block) before the process exits. An `atexit` hook closes leftovers with `fail`; a process killed outright closes nothing, and its subscribers get `fail` after the server's idle timeout.

A stream belongs to the publisher that started it: another process cannot take it over.

## 5. Resume and stop

A chat interface usually needs two more routes. Shape them like the application's other routes and put them behind the same authorization.

- **Resume.** Returns a new ticket for the conversation's run in flight, `iq.ticket(stream_id)` with the stored id, or an empty answer (such as `204`) when there is none. The page calls it after a reload; the server replays the stream from its first frame. Record `conversation → stream id` when a run starts and remove it when the run ends: in memory for a single process, in the application's shared store (database, Redis) when several processes serve it.
- **Stop.** Cancels the run: `task.cancel()` for an asyncio task (the `async with` block closes with `fail`), the framework's own cancel call, or a flag the run checks. A page that stops listening does not stop the run; only this route does. The request must reach the process that runs it. When the page proves ownership with the ticket's token instead of the application's session, check it with `iq.verify("sub", token, stream_id)`.

## 6. Read the stream in the page

Nothing of this package runs in the browser. The page installs `@iq-stream/iq-stream` and imports only its browser subpaths:

- **`useChat`**: `chatTransport` from `@iq-stream/iq-stream/ai-sdk`, with `start` (posts to the start route, returns the ticket), `resume` (the resume route's ticket, or `null`) and `stop`; pass `resume: true` to `useChat` so that a reloaded page continues the answer.
- **AG-UI**: `StreamAgent` from `@iq-stream/iq-stream/ag-ui`, whose `start(input)` posts the run's input and returns the ticket; CopilotKit and other AG-UI front ends accept it where they accept an `HttpAgent`.
- **Anything else**: `subscribe(ticket.url, { onFrame, onClose })` or `frames(ticket.url, { parse: JSON.parse })` from `@iq-stream/iq-stream/client`, or a bare `EventSource`.

A subscription ends once, and the page handles each outcome: `end` (complete), `fail` (failed or cancelled; show it as such), `gone` (the stream is over and missed frames no longer exist: load the answer from the application), `refused` (bad or expired token: get a new ticket). Close subscriptions when the view goes away. The npm package's README has the details.

## 7. Test

- `RecordingPublisher` and `AsyncRecordingPublisher` from `iq_stream.testing` have the publishers' surface in memory: pass them where the code takes a publisher (type parameters with `PublisherLike` / `AsyncPublisherLike`) and assert on `data`, `frames` and `outcome`. `fail()` makes one give up as a real publisher does.
- For integration tests against a real server, the package ships a pytest plugin (`pytest_plugins = ["iq_stream.testing.pytest_plugin"]` in the top-level `conftest.py`) with `iq_client` and `subscribe_in_background()`; see the README.
- By hand: start a chat and `curl -N "<ticket url>"` (frames arrive as generated, then `iq:end`); reload mid-answer (it continues); open the conversation after the end (it loads from the application); stop an answer (the run stops on the server); kill the worker mid-run (the page gets a failure).

## Checklist

- The secret and `IQClient` live in backend code only; the page sees only tickets.
- Every route that hands out a ticket is behind the application's authorization; tickets are not logged.
- Each answer gets a new stream id; the run receives the id, the page the ticket.
- The start route answers at once, and the process that runs the agent lives until the close line.
- Each run sends its protocol's final event, then closes once: `fail` for failures and cancels.
- The answer is saved before the close, and the page loads it on `gone`.
- Frames stay under the frame limit and carry no internal error details.
- Resume and stop routes exist when the interface needs them.
