"""What a cluster of servers asks of a publisher (the server's README, "Run several servers"). An answer passed
through from another server closes its connection; a ``503`` also says that Redis, a starting server or the server
that runs the stream cannot be reached now; and once a crashed server is removed, its stream ids are free again.
Every rule holds against a single server too: a cluster is what makes them matter.

The tests over HTTP play the server with a socket server of their own. It answers with ``Connection: close`` and
closes its side right after, as a cluster member does for every request it passed through and every ``503``, and it
keeps reading: a client that wrote another request on that connection would show there."""

from __future__ import annotations

import asyncio
import json
import socket
import threading
import time
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any

import pytest
from fakes import SECRET, STREAM, Harness, answer, open_, until

from iq_stream import IQClient, IQError, PublishResult

UNAVAILABLE = {"error": "unavailable"}


@dataclass
class Reply:
    """One scripted answer: given on the request's head, or once the body holds ``after``."""

    status: int
    body: dict[str, object] = field(default_factory=lambda: {})
    after: bytes | None = None
    headers: dict[str, str] = field(default_factory=lambda: {})


@dataclass
class Seen:
    """A request as the server received it, alone on its connection."""

    method: str
    path: str
    headers: dict[str, str]
    body: bytes = b""
    #: What came on the connection after the answer: the rest of a body the server did not wait for.
    later: bytes = b""
    ended: threading.Event = field(default_factory=threading.Event)

    @property
    def another_request_on_its_connection(self) -> bool:
        return b" HTTP/1.1\r\n" in self.later


class Member:
    """A cluster member that answers from a script, in the order the requests come."""

    def __init__(self, *replies: Reply) -> None:
        self._replies = list(replies)
        self._lock = threading.Lock()
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self._listener.getsockname()[1]}"
        self.seen: list[Seen] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def __enter__(self) -> Member:
        return self

    def __exit__(self, *exc: object) -> None:
        self._listener.close()

    async def settled(self) -> list[Seen]:
        """Every request, once each connection has ended."""
        await until(lambda: all(seen.ended.is_set() for seen in self.seen), "every connection to end")
        return self.seen

    def _accept(self) -> None:
        while True:
            try:
                connection, _ = self._listener.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(connection,), daemon=True).start()

    def _serve(self, connection: socket.socket) -> None:
        seen: Seen | None = None
        with connection:
            connection.settimeout(5)
            try:
                data = b""
                while b"\r\n\r\n" not in data:
                    chunk = connection.recv(65536)
                    if not chunk:
                        return
                    data += chunk
                head, body = data.split(b"\r\n\r\n", 1)
                request_line, *lines = head.decode("latin-1").split("\r\n")
                method, path, _ = request_line.split(" ", 2)
                headers = {name.strip().lower(): value.strip() for name, _, value in (h.partition(":") for h in lines)}
                with self._lock:
                    seen = Seen(method, path, headers)
                    self.seen.append(seen)
                    reply = self._replies.pop(0) if self._replies else Reply(500, {"error": "unscripted"})
                length = int(headers.get("content-length", "0"))
                while len(body) < length or (reply.after is not None and reply.after not in body):
                    chunk = connection.recv(65536)
                    if not chunk:
                        break
                    body += chunk
                seen.body = body
                payload = json.dumps(reply.body).encode()
                head_lines = [
                    f"HTTP/1.1 {reply.status} {HTTPStatus(reply.status).phrase}",
                    "Content-Type: application/json",
                    f"Content-Length: {len(payload)}",
                    "Connection: close",
                    *(f"{name}: {value}" for name, value in reply.headers.items()),
                ]
                connection.sendall("\r\n".join(head_lines).encode() + b"\r\n\r\n" + payload)
                connection.shutdown(socket.SHUT_WR)
                while chunk := connection.recv(65536):
                    seen.later += chunk
            except OSError:
                pass
            finally:
                if seen is not None:
                    seen.ended.set()


def client(server: Member, errors: list[IQError] | None = None) -> IQClient:
    handler = None if errors is None else errors.append
    return IQClient(server.url, "demo-app", SECRET, min_open=0, error_handler=handler)


async def publish(kind: str, iq: IQClient, *frames: str, before_close: Any = None) -> PublishResult:
    """Publishes ``frames`` and closes with ``end``; ``before_close`` is awaited in between."""
    pub = iq.publisher(STREAM) if kind == "sync" else iq.apublisher(STREAM)
    for frame in frames:
        pub.send(frame)
    if before_close is not None:
        await before_close(pub)
    if kind == "sync":
        return await asyncio.to_thread(pub.close)
    return await pub.close()


async def reserve(kind: str, iq: IQClient) -> PublishResult:
    return await asyncio.to_thread(iq.reserve, STREAM) if kind == "sync" else await iq.areserve(STREAM)


async def close_stream(kind: str, iq: IQClient) -> PublishResult:
    return await asyncio.to_thread(iq.close_stream, STREAM) if kind == "sync" else await iq.aclose_stream(STREAM)


def result(status: int, **fields: object) -> PublishResult:
    return PublishResult(status=status, **fields)  # type: ignore[arg-type]


# Rules 1 and 2: Connection: close, and a 503 or a lost connection retried on a new connection.


async def test_a_503_that_closes_its_connection_is_retried_on_a_new_one_and_the_stream_goes_on(kind: str) -> None:
    errors: list[IQError] = []
    with Member(
        Reply(503, UNAVAILABLE),
        Reply(200, {"stream": STREAM, "lastEventId": 0, "closed": False}),
        Reply(200, {"stream": STREAM, "lastEventId": 1, "closed": True, "outcome": "end"}, after=b'"close"'),
    ) as server:
        assert await publish(kind, client(server, errors), "a") == result(
            200, last_event_id=1, closed=True, outcome="end"
        )
        seen = await server.settled()
    assert errors == [], "the close that follows a complete answer is no error"
    assert [request.headers.get("transfer-encoding") for request in seen] == ["chunked", None, "chunked"]
    assert [request.headers.get("last-event-id") for request in seen] == [None, None, "0"], (
        "the stream was never answered for before the probe: it may open it"
    )
    assert b'{"data":"a"}' in seen[2].body
    assert b'{"close":"end"}' in seen[2].body
    assert not any(request.another_request_on_its_connection for request in seen)


async def test_after_an_answer_that_closes_its_connection_the_continuation_opens_a_new_one(kind: str) -> None:
    errors: list[IQError] = []
    with Member(
        Reply(408, {"error": "read_timeout", "lastEventId": 1, "closed": False}, after=b'"data"'),
        Reply(200, {"stream": STREAM, "lastEventId": 2, "closed": True, "outcome": "end"}, after=b'"close"'),
    ) as server:

        async def continued(pub: Any) -> None:
            await until(lambda: len(server.seen) == 2, "the continuation")
            pub.send("b")

        outcome = await publish(kind, client(server, errors), "a", before_close=continued)
        assert outcome == result(200, last_event_id=2, closed=True, outcome="end")
        seen = await server.settled()
    assert errors == []
    assert [request.headers.get("last-event-id") for request in seen] == [None, "1"]
    assert b'{"data":"b"}' in seen[1].body
    assert b'{"data":"a"}' not in seen[1].body, "the server holds it"
    assert not any(request.another_request_on_its_connection for request in seen)


async def test_reserve_and_close_stream_retry_a_503_on_a_new_connection(kind: str) -> None:
    with Member(
        Reply(503, UNAVAILABLE),
        Reply(200, {"stream": STREAM, "lastEventId": 0, "closed": False}),
        Reply(503, UNAVAILABLE),
        Reply(200, {"stream": STREAM, "lastEventId": 0, "closed": True, "outcome": "fail", "reason": "publisher"}),
    ) as server:
        iq = client(server)
        assert await reserve(kind, iq) == result(200, last_event_id=0, closed=False)
        assert (await close_stream(kind, iq)).outcome == "fail"
        seen = await server.settled()
    assert [request.body for request in seen] == [b"", b"", b'{"close":"fail"}\n', b'{"close":"fail"}\n']
    assert all("last-event-id" not in request.headers for request in seen), "both may open the stream"
    assert not any(request.another_request_on_its_connection for request in seen)


# Rule 3: Last-Event-ID on every request after the first answer, so a stream a crashed server ran is not opened again.


async def test_a_stream_whose_server_crashed_ends_with_stream_unknown_and_is_never_opened_again(kind: str) -> None:
    h = Harness(kind)
    pub = h.publisher()
    pub.send("a")
    first = await h.request(0)
    await until(lambda: len(first.data) == 1)
    first.respond(408, lastEventId=1, closed=False, error="read_timeout")
    second = await h.request(1)
    pub.send("b")
    await until(lambda: len(second.data) == 1)
    # The server that runs the stream crashes: the request loses its connection. Until the others remove it, each
    # try gets a 503; then the stream is gone, and its id is free again.
    h.transport.on_post = lambda body, n: answer(503, **UNAVAILABLE) if n < 3 else answer(409, error="stream_unknown")
    second.respond(0)
    await until(lambda: not pub.alive)
    assert pub.send("c") is False
    assert await h.close(pub) == result(409, closed=False, error="stream_unknown")
    assert [(error.status, error.code) for error in h.errors] == [(409, "stream_unknown")]
    assert [request.continues for request in h.transport.requests] == [None, 1]
    assert h.transport.posts == ["", "", "", ""], "probes only: a close line would have nothing to close"
    assert h.transport.continued == [1, 1, 1, 1]


async def test_a_crash_that_outlasts_retry_budget_fails_with_unavailable_and_every_request_continues(kind: str) -> None:
    h = Harness(kind, retry_budget=0.5)
    pub = h.publisher()
    pub.send("a")
    first = await h.request(0)
    await until(lambda: len(first.data) == 1)
    first.respond(408, lastEventId=1, closed=False, error="read_timeout")
    h.transport.on_post = lambda body, n: answer(503, **UNAVAILABLE)
    (await h.request(1)).respond(0)
    outcome = await h.close(pub)
    assert (outcome.status, outcome.closed, outcome.error) == (503, False, "unavailable")
    assert [(error.status, error.code) for error in h.errors] == [(503, "unavailable")]
    assert set(h.transport.closes) == {"fail"}, "the close out of band was tried"
    assert set(h.transport.continued) == {1}, "the probes and the close continue the stream"


# Rule 4: reserve() retries briefly, since a page often waits on the request that calls it.


async def test_reserve_retries_a_503_and_a_lost_connection_then_returns(kind: str) -> None:
    h = Harness(kind)
    replies = [answer(503, **UNAVAILABLE), answer(0), open_(0)]
    h.transport.on_post = lambda body, n: replies[n]
    assert await reserve(kind, h.client) == result(200, last_event_id=0, closed=False)
    assert h.transport.posts == ["", "", ""]
    assert h.transport.continued == [None, None, None], "it may open the stream"
    assert all(h.client.verify("pub", token, STREAM) for token in h.transport.post_tokens)

    started = Harness(kind)
    replies = [answer(503, **UNAVAILABLE), answer(409, error="publisher_active")]
    started.transport.on_post = lambda body, n: replies[n]
    assert (await reserve(kind, started.client)).error == "publisher_active", "an earlier try was taken: reserved"
    assert len(started.transport.posts) == 2


async def test_reserve_gives_up_on_503s_after_about_three_seconds_not_after_retry_budget(kind: str) -> None:
    h = Harness(kind)
    assert h.client._core.settings.retry_budget == 10  # pyright: ignore[reportPrivateUsage]
    h.transport.on_post = lambda body, n: answer(503, **UNAVAILABLE)
    began = time.monotonic()
    with pytest.raises(IQError) as refused:
        await reserve(kind, h.client)
    elapsed = time.monotonic() - began
    assert 2.9 <= elapsed < 3.6, f"gave up after {elapsed:.2f} s"
    assert (refused.value.status, refused.value.code, refused.value.stream_id) == (503, "unavailable", STREAM)
    assert len(h.transport.posts) >= 5
    assert 9.9 < h.transport.timeouts[0] <= 10.0, "the first try waits as long as before"


async def test_reserve_retries_only_what_says_not_now_and_not_at_all_with_retry_budget_zero(kind: str) -> None:
    refused = Harness(kind)
    refused.transport.on_post = lambda body, n: answer(401, error="unauthorized")
    with pytest.raises(IQError):
        await reserve(kind, refused.client)
    assert len(refused.transport.posts) == 1

    off = Harness(kind, retry_budget=0)
    off.transport.on_post = lambda body, n: answer(503, **UNAVAILABLE)
    with pytest.raises(IQError):
        await reserve(kind, off.client)
    assert len(off.transport.posts) == 1


# Rule 5: a redirect is for browsers. A publish never follows one.


async def test_a_redirect_is_a_refusal_and_is_never_followed(kind: str) -> None:
    errors: list[IQError] = []
    moved = Reply(307, headers={"Location": "/elsewhere"})
    with Member(moved, moved, moved) as server:
        iq = client(server, errors)
        outcome = await publish(kind, iq, "a")
        assert (outcome.status, outcome.closed) == (307, False)
        assert [error.status for error in errors] == [307]
        with pytest.raises(IQError) as reserved:
            await reserve(kind, iq)
        assert reserved.value.status == 307
        with pytest.raises(IQError):
            await close_stream(kind, iq)
        seen = await server.settled()
    assert [request.path for request in seen] == [f"/{STREAM}"] * 3
