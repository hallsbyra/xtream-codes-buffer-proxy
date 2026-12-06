"""Movie and episode cache.

Each title is downloaded to one sparse file on disk. The downloader keeps a
window of buffer minutes ahead of where the TV plays, also while the TV is
paused. What has been played is punched out of the file again, so a long 4K
film fits in a few gigabytes. Only the title watched last downloads; the
others keep what they have for a while in case the viewer goes back.

Readers are served from the file and wait for bytes that have not arrived;
when a reader seeks outside what is being fetched, the downloader moves there.
"""

from __future__ import annotations

import asyncio
import ctypes
import ctypes.util
import json
import logging
import os
import re
import shutil
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path

import aiohttp

from .config import Settings
from .connection import ProviderConnection, Revoked
from .diskio import pwrite_all
from .live import TsClock
from .meter import Notifier, RateMeter
from .rangeset import RangeSet
from .tunables import Tunables
from .upstream import CHUNK, Upstream, UpstreamError, VpnDown

log = logging.getLogger(__name__)

# A reader just ahead of the download position waits instead of moving it.
JUMP_SLACK = 8 * 1024 * 1024
META_SAVE_BYTES = 32 * 1024 * 1024
MAX_FAILURES = 6
# Below this much free disk nothing is downloaded, not even what is playing.
CRITICAL_FREE_BYTES = 512 * 1024 * 1024
# Statuses where retrying the same request will not help.
FATAL_STATUSES = {400, 401, 404, 410, 416}
# Container headers and indexes live at the start or end of the file; keep them.
KEEP_EDGE_BYTES = 16 * 1024 * 1024
# Keep this much playback behind the viewer for short rewinds; more for
# catch-up, where skipping back is how the TV moves around a programme.
KEEP_BEHIND_SECONDS = 5 * 60
TIMESHIFT_KEEP_BEHIND_SECONDS = 30 * 60
# A full buffer starts downloading again when it has drained to this share.
REFILL_AT = 0.8
# The buffer is never cut below this by the cache size.
MIN_WINDOW_SECONDS = 60
# Byte rate assumed when the title's duration is unknown (about 20 Mbit/s).
FALLBACK_BYTE_RATE = 2.5 * 1024 * 1024
# Above UHD Blu-ray rates; a duration giving more than this is not seconds.
MAX_BYTE_RATE = 100_000_000 / 8
# A catch-up programme may still be on air and grow. While it is watched and
# downloaded to its end, ask this often whether the provider has more, and
# stop asking after this many answers without.
GROWTH_CHECK_SECONDS = 30
GROWTH_CHECKS_WITHOUT = 3
# Playback time a catch-up programme's bitrate is measured over: its length
# in the URL is that of the whole programme, not of what is recorded yet.
RATE_SAMPLE_SECONDS = 20
# How long the provider is asked where a minute starts, also while that
# minute is not recorded yet; the TV's request waits that long and a little.
OFFSET_TIMEOUT = 25
# The provider refuses a connection opened right after a short one closed;
# wait this long after asking where a minute starts or for more. Asked again
# after a busy answer, the wait doubles up to this many times as long.
PROVIDER_PAUSE_SECONDS = 1
BUSY_PAUSES_MAX = 8
# Waiting for a minute not recorded yet: give up when the programme has not
# grown for this long, as it is no longer on air.
NOT_GROWING_SECONDS = 15
# A TV opening a catch-up programme on air this near the end of what is
# known gets the size asked again first, if older than this. On air: grown
# this recently.
FRESH_SIZE_NEAR_END_SECONDS = 120
FRESH_SIZE_SECONDS = 5
FRESH_SIZE_TIMEOUT = 5
ON_AIR_SECONDS = 5 * 60
TS_PACKET = 188


@dataclass
class OffsetAsk:
    """A TV's question where a minute of a catch-up programme starts,
    waiting for the provider connection."""

    upstream_path: str
    headers: dict[str, str]
    answer: asyncio.Future
    deadline: float
    # The provider's last answer: the end of what is recorded, as the
    # minute before is still on air. Asked again once the copy is longer.
    live_end: int | None = None
    # While waiting for that: the copy's size seen, and when it last grew
    size_seen: int = 0
    grew_at: float = 0.0
    # Busy answers so far, and not to ask again before this
    busy: int = 0
    retry_at: float = 0.0
    # Requests waiting for the answer
    waiters: int = 0


class NotRecordedYet(Exception):
    """The TV asked for a minute of a programme on air that is not recorded
    yet, or moved on before it was."""


# An answer to a request for an offset that has no use for it any more.
LATER = object()


def plausible_seconds(duration: float | None, size: int | None) -> float | None:
    """Some providers give the duration in minutes where seconds belong."""
    if duration and size and size / duration > MAX_BYTE_RATE and size / (duration * 60) <= MAX_BYTE_RATE:
        return duration * 60
    return duration


class NotCacheable(Exception):
    """The provider gave no file size or ignored Range; relay the stream instead."""


@dataclass(eq=False)
class Reader:
    peer: str
    pos: int
    started: float = field(default_factory=time.time)
    waiting: bool = False
    # Set while the reader looks like a player reading the container index
    # at the end of the file: playback starts counting once it reaches this.
    probe_until: int | None = None


_libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
_libc.fallocate.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_longlong, ctypes.c_longlong]
_FALLOC_FL_KEEP_SIZE = 0x01
_FALLOC_FL_PUNCH_HOLE = 0x02


def punch_hole(fd: int, offset: int, length: int) -> None:
    """Give the disk blocks of a byte range back without changing file size."""
    if _libc.fallocate(fd, _FALLOC_FL_KEEP_SIZE | _FALLOC_FL_PUNCH_HOLE, offset, length) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))


class VodFile:
    def __init__(self, cache: VodCache, kind: str, stream_id: str, ext: str) -> None:
        self.cache = cache
        self.kind = kind
        self.stream_id = stream_id
        self.ext = ext
        self.key = f"{kind}_{stream_id}"
        self.path = cache.dir / f"{self.key}.{ext}"
        self.meta_path = cache.dir / f"{self.key}.json"
        self.size: int | None = None
        # As the provider gave it; see the duration property
        self._duration: float | None = None
        self.content_type = "application/octet-stream"
        self.ranges = RangeSet()
        self.last_read = time.time()
        # Where the TV last read; the buffer window is measured from here.
        self.play_pos = 0
        self.readers: set[Reader] = set()
        self.state = "idle"
        self.error: UpstreamError | None = None
        self.last_error: str | None = None
        self.capped = False
        # The provider's API was asked for the duration
        self.duration_asked = False
        self.uncacheable = False
        # The provider's file changed under us; the cache must be rebuilt
        self.stale = False
        self._punch_unsupported = False
        # Catch-up: bytes per second of playback, measured from its PCR
        self.measured_rate: float | None = None
        # Catch-up: when the provider last gave the size, timed checks for
        # more answered without more since, and checks finished in total
        self._size_checked = 0.0
        self._without_growth = 0
        self.growth_checks = 0
        self._growth_asked = False
        # Catch-up: byte offset where each minute after the start begins
        # (None: the provider gave no usable answer), and the questions
        # waiting for the provider connection.
        self.offsets: dict[int, int | None] = {}
        self._offset_asks: dict[int, OffsetAsk] = {}
        # When a question to the provider last ended (loop time), and when
        # the copy last grew (wall time)
        self._asked_at = 0.0
        self._grew_at = 0.0
        self.write_pos: int | None = None
        self.rate = RateMeter()
        # Provider path including credentials; kept in memory only.
        self._upstream_path: str | None = None
        self._headers: dict[str, str] = {}
        self._want_foreground = False
        self._preempted = False
        self._full = False
        self._task: asyncio.Task | None = None
        self._fetch_task: asyncio.Task | None = None
        self._wake = asyncio.Event()
        self._ready = asyncio.Event()
        self._changed = Notifier()
        self._fd: int | None = None
        self._unsaved = 0
        self._ready_waiters = 0
        self._deleted = False

    # --- connection holder protocol -------------------------------------

    @property
    def label(self) -> str:
        return f"{self.kind} {self.stream_id}"

    def preempt(self) -> None:
        self._preempted = True
        self._want_foreground = False
        if self._fetch_task:
            self._fetch_task.cancel()

    # --- state ------------------------------------------------------------

    @property
    def complete(self) -> bool:
        return self.size is not None and self.ranges.first_missing(0, self.size) is None

    @property
    def downloaded(self) -> int:
        return self.ranges.total()

    @property
    def downloading(self) -> bool:
        return self.write_pos is not None

    @property
    def duration(self) -> float | None:
        return plausible_seconds(self._duration, self.size)

    @duration.setter
    def duration(self, value: float | None) -> None:
        self._duration = value

    @property
    def byte_rate(self) -> float:
        """Bytes per second of playback."""
        if self.measured_rate:
            return self.measured_rate
        if self.size and self.duration:
            return self.size / self.duration
        return FALLBACK_BYTE_RATE

    @property
    def keep_behind_seconds(self) -> int:
        return TIMESHIFT_KEEP_BEHIND_SECONDS if self.kind == "timeshift" else KEEP_BEHIND_SECONDS

    @property
    def ahead_bytes(self) -> int:
        return self.ranges.covered_from(self.play_pos)

    def window_bytes(self) -> int:
        """The buffer setting in bytes, cut to what the cache holds besides
        the minutes kept behind the viewer and the file's ends. A window the
        cache cannot hold would cap the title and leave the TV waiting for
        every chunk once the buffer has drained."""
        wanted = int(self.cache.tunables.buffer_seconds * self.byte_rate)
        room = (
            self.cache.settings.vod_cache_bytes
            - int(self.keep_behind_seconds * self.byte_rate)
            - 2 * KEEP_EDGE_BYTES
        )
        return min(wanted, max(room, int(MIN_WINDOW_SECONDS * self.byte_rate)))

    @property
    def window_limited(self) -> bool:
        """The cache size, not the buffer setting, limits the window."""
        return self.window_bytes() < int(self.cache.tunables.buffer_seconds * self.byte_rate)

    @property
    def current(self) -> bool:
        return self.cache.connection.is_current(self.label)

    def _looks_like_probe(self, pos: int) -> bool:
        """A read opened near the end of the file, far ahead of playback, is
        a player reading the container index kept there."""
        return self.size is not None and pos >= self.size - KEEP_EDGE_BYTES and pos > self.play_pos + JUMP_SLACK

    def _window_open(self) -> bool:
        """Below the buffer window; refills only after draining a bit, so a
        full buffer does not reconnect for every chunk the TV reads."""
        if self.size is not None and self.play_pos + self.ahead_bytes >= self.size:
            return False
        limit = self.window_bytes() * (REFILL_AT if self._full else 1)
        self._full = self.ahead_bytes >= limit
        return not self._full

    def _next_fetch(self, at: int | None = None) -> int | None:
        """The one place that decides what to download: the offset to fetch
        from next, or None to wait. A download that has reached offset at
        asks with at, and goes on while the answer is at."""
        if self.error or self.uncacheable or self.stale or self._deleted or not self.current:
            return None
        if self.size is None:
            # Fetching from the start tells the size.
            wanted = self.readers or self._want_foreground or self._ready_waiters
            return 0 if wanted else None
        free = self.cache.disk_free()
        if free < CRITICAL_FREE_BYTES:
            return None
        if at is not None and (at >= self.size or self.ranges.covered_from(at)):
            # Ran into bytes we already have; continue at the next gap.
            at = None
        if self._growth_asked:
            return self.size
        # A reader waiting for bytes comes first, the one nearest the start
        # first. When it is just ahead of the download it waits for it.
        waits = (self.ranges.first_missing(r.pos, self.size) for r in self.readers if r.waiting)
        wait = min((w for w in waits if w is not None), default=None)
        if wait is not None:
            return at if at is not None and at <= wait <= at + JUMP_SLACK else wait
        # Keep going for a player reading the index at the end of the file,
        # which the window does not cover, instead of a request per chunk.
        if at is not None and any(
            r.probe_until is not None and r.pos <= at <= r.pos + JUMP_SLACK for r in self.readers
        ):
            return at
        target = self.ranges.first_missing(self.play_pos, self.size)
        if target is None and self._growth_due():
            return self.size
        disk_low = free < self.cache.settings.min_free_bytes
        if target is None or self.capped or disk_low or not self._window_open():
            return None
        # Fill the window, but not behind where the TV plays.
        return at if at is not None and at >= self.play_pos else target

    def _growth_due(self) -> bool:
        """Watched to the end of what is recorded: time to ask for more?"""
        return (
            self.kind == "timeshift"
            and (bool(self.readers) or time.time() - self.last_read < GROWTH_CHECK_SECONDS)
            and self._without_growth < GROWTH_CHECKS_WITHOUT
            and time.time() - self._size_checked >= GROWTH_CHECK_SECONDS
        )

    async def check_growth(self, timeout: float = 20, *, rearm: bool = True) -> None:
        """Ask the provider at once whether a catch-up programme has grown,
        for a TV asking for bytes past the end we know. rearm: also go on
        checking on the timer, if it had stopped finding more."""
        if self.kind != "timeshift" or self.size is None:
            return
        done = self.growth_checks
        self._growth_asked = True
        if rearm:
            self._without_growth = 0
        self._want_foreground = self.cache.connection.holder is not self
        self._replan()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while self.growth_checks == done and not self.error and self.current and loop.time() < deadline:
            await self._changed.wait(1)
        self._growth_asked = False

    async def refresh_size(self, pos: int) -> None:
        """A TV opening a catch-up programme on air near the end of what we
        know: ask the provider for the size first, so the TV is told as much
        as the provider has, as without the proxy, and does not run out and
        open the programme again sooner."""
        if (
            self.kind != "timeshift"
            or self.size is None
            or self._without_growth >= GROWTH_CHECKS_WITHOUT
            or time.time() - self._grew_at >= ON_AIR_SECONDS
            or self.size - pos >= FRESH_SIZE_NEAR_END_SECONDS * self.byte_rate
            or time.time() - self._size_checked < FRESH_SIZE_SECONDS
        ):
            return
        await self.check_growth(FRESH_SIZE_TIMEOUT, rearm=False)

    async def offset_of(
        self, minutes: int, upstream_path: str, headers: dict[str, str], gone: Callable[[], bool]
    ) -> int | None:
        """Where the catch-up programme reaches the given number of minutes
        past its start. The provider joins archive minutes end to end, so
        that is the size of the programme that long, which upstream_path
        asks for. Asked once per minute, on this copy's provider connection;
        None when the provider gives no plausible answer, or none in time.
        Raises NotRecordedYet for a minute of a programme on air that is not
        recorded in time, or when the TV moved on: gone() says it hung up."""
        if minutes in self.offsets:
            return self.offsets[minutes]
        loop = asyncio.get_running_loop()
        ask = self._offset_asks.get(minutes)
        if ask is None:
            for other, waiting in list(self._offset_asks.items()):
                if waiting.live_end is not None:
                    # The TV moved on from a minute not recorded yet.
                    self._answer_offset(other, LATER)
            ask = self._offset_asks[minutes] = OffsetAsk(
                upstream_path, headers, loop.create_future(), loop.time() + OFFSET_TIMEOUT
            )
            self._replan()
        ask.waiters += 1
        try:
            while not ask.answer.done() and not gone() and loop.time() < ask.deadline + 5:
                await asyncio.wait([ask.answer], timeout=1)
        finally:
            ask.waiters -= 1
            if not ask.waiters and not ask.answer.done():
                # Nobody waits for the answer any more.
                self._answer_offset(minutes, LATER)
        answer = ask.answer.result() if ask.answer.done() else LATER
        if answer is LATER:
            raise NotRecordedYet()
        return answer

    def _next_ask(self) -> tuple[int, OffsetAsk] | None:
        """The question for the provider to ask next, if any. One waiting
        for a minute not recorded yet waits for readers wanting bytes."""
        for minutes, ask in self._offset_asks.items():
            if ask.live_end is None:
                return minutes, ask
        if not self._offset_asks:
            return None
        target = self._next_fetch()
        if target is not None and self.size is not None and target < self.size:
            return None
        return next(iter(self._offset_asks.items()))

    @property
    def _asking(self) -> bool:
        """A question waits that a running download must make way for."""
        return any(ask.live_end is None for ask in self._offset_asks.values())

    async def _provider_pause(self, not_before: float = 0.0) -> None:
        loop = asyncio.get_running_loop()
        wait = max(self._asked_at + PROVIDER_PAUSE_SECONDS, not_before) - loop.time()
        if wait > 0:
            await asyncio.sleep(wait)

    async def _offset_step(self, minutes: int, ask: OffsetAsk) -> None:
        """One step towards where an asked-for minute starts, on the
        downloader's turn: ask the provider, or, while that minute is not
        recorded yet, whether the programme has grown."""
        loop = asyncio.get_running_loop()
        if loop.time() >= ask.deadline:
            if ask.live_end is not None:
                log.info("%s: minute %d was not recorded in time", self.label, minutes)
                self._answer_offset(minutes, LATER)
            else:
                log.info("%s: no answer in time where minute %d starts", self.label, minutes)
                self._answer_offset(minutes, None)
            return
        assert self.size is not None
        if ask.live_end is not None and self.size <= ask.live_end:
            if self.size > ask.size_seen:
                ask.size_seen, ask.grew_at = self.size, loop.time()
            elif loop.time() - ask.grew_at >= NOT_GROWING_SECONDS:
                # Not on air: the programme ends before that minute.
                log.info("%s: no longer grows; minute %d is not in it", self.label, minutes)
                self._answer_offset(minutes, None)
                return
            await self._check_growth_now()
        else:
            await self._provider_pause(ask.retry_at)
            await self._ask_offset(minutes, ask)

    async def _check_growth_now(self) -> None:
        assert self.size is not None
        # Asked for, not on the timer: does not count towards giving up.
        self._growth_asked = True
        try:
            await self._fetch(self.size)
        except (aiohttp.ClientError, TimeoutError, OSError, UpstreamError) as exc:
            if self.stale:
                self._drop_offset_asks()
                return
            log.info("%s: could not ask for more (%s)", self.label, exc)
            self._growth_checked(grew=None)

    async def _ask_offset(self, minutes: int, ask: OffsetAsk) -> None:
        upstream = self.cache.upstream
        loop = asyncio.get_running_loop()
        total: int | None = None
        status = 0
        try:
            async with await upstream.get(
                upstream.url(ask.upstream_path), dict(ask.headers, Range="bytes=0-0")
            ) as resp:
                status = resp.status
                if status == 206:
                    total = _parse_content_range(resp)[1]
                elif status == 200:
                    total = resp.content_length
        except (aiohttp.ClientError, TimeoutError, OSError, UpstreamError) as exc:
            log.info("%s: could not ask where minute %d starts (%s)", self.label, minutes, exc)
        finally:
            self._asked_at = loop.time()
        if status not in (200, 206) and status not in FATAL_STATUSES:
            # Busy or failing for now, e.g. still counting the stream just
            # closed, which one connection at a time makes likely: ask again,
            # a little later each time.
            if status:
                log.info("%s: no answer where minute %d starts (%d)", self.label, minutes, status)
            ask.busy += 1
            ask.retry_at = self._asked_at + PROVIDER_PAUSE_SECONDS * min(2**ask.busy, BUSY_PAUSES_MAX)
            return
        assert self.size is not None
        if total is not None and self.kind == "timeshift" and total >= self.size:
            # The programme reaches no further than the end of what is
            # recorded, as the minute before is still on air, or our size is
            # old. Not where the minute starts: ask again once the copy is
            # longer. Unless far short of where the bitrate puts the minute:
            # skipped past what is recorded, which waiting will not fix soon.
            if total < self._expected_offset(minutes) / 2 - 8 * 1024 * 1024:
                log.info("%s: minute %d is not recorded yet (provider said %d)", self.label, minutes, total)
                self._answer_offset(minutes, LATER)
                return
            if ask.live_end is None:
                log.info("%s: minute %d is at the end of what is recorded; waiting for more", self.label, minutes)
                ask.size_seen, ask.grew_at = self.size, loop.time()
            ask.live_end = total
            return
        offset = total if total is not None and self._plausible_offset(minutes, total) else None
        log.info("%s: minute %d starts at %s (provider said %s)", self.label, minutes, offset, total)
        self.offsets[minutes] = offset
        self._save_meta()
        self._answer_offset(minutes, offset)

    def _expected_offset(self, minutes: int) -> float:
        return minutes * 60 * self.byte_rate

    def _plausible_offset(self, minutes: int, offset: int) -> bool:
        """Whole TS packets, inside the file, and not far from where the
        bitrate puts that minute."""
        expected = self._expected_offset(minutes)
        return (
            offset % TS_PACKET == 0
            and 0 < offset < (self.size or 0)
            and abs(offset - expected) <= expected / 2 + 8 * 1024 * 1024
        )

    def _answer_offset(self, minutes: int, offset: int | None | object) -> None:
        ask = self._offset_asks.pop(minutes, None)
        if ask and not ask.answer.done():
            ask.answer.set_result(offset)
            self._kick()

    def _drop_offset_asks(self) -> None:
        for minutes in list(self._offset_asks):
            self._answer_offset(minutes, None)

    def _idle_state(self) -> str:
        if self.complete:
            return "complete"
        if self.error:
            return "error"
        if not self.current:
            return "stopped"
        if self._full or (self.size is not None and self.play_pos + self.ahead_bytes >= self.size):
            return "full"
        return "paused"

    # --- entry points used by request handlers ------------------------------

    def request(self, upstream_path: str, headers: dict[str, str]) -> None:
        """A new request from the TV: take the provider connection if needed."""
        self._upstream_path = upstream_path
        self._headers = headers
        self.error = None
        self.last_read = time.time()
        if not self.complete and self.cache.connection.holder is not self:
            self._want_foreground = True
        self._kick()

    async def wait_ready(self, timeout: float = 90) -> None:
        if self.uncacheable:
            raise NotCacheable()
        if self.size is not None:
            return
        self._ready.clear()
        self._wake.set()
        self._ready_waiters += 1
        try:
            await asyncio.wait_for(self._ready.wait(), timeout)
        except TimeoutError:
            raise UpstreamError(504, "provider did not answer in time") from None
        finally:
            self._ready_waiters -= 1
        if self.uncacheable:
            raise NotCacheable()
        if self.size is None:
            raise self.error or UpstreamError(502 if self.current else 503)

    def open_reader(self, peer: str, pos: int) -> Reader:
        reader = Reader(peer, pos)
        self.readers.add(reader)
        if self._looks_like_probe(pos):
            reader.probe_until = pos + JUMP_SLACK
        else:
            self.play_pos = pos
        return reader

    def close_reader(self, reader: Reader) -> None:
        self.readers.discard(reader)
        self.last_read = time.time()
        self._kick()

    async def wait_data(self, reader: Reader) -> int:
        """Bytes available at reader.pos, waiting for the download if needed.
        Returns 0 at end of file."""
        assert self.size is not None
        requested = False
        while True:
            available = self.ranges.covered_from(reader.pos)
            if available or reader.pos >= self.size:
                reader.waiting = False
                return available
            if self.error:
                reader.waiting = False
                raise self.error
            if self._deleted:
                reader.waiting = False
                raise UpstreamError(410, "title was removed from the cache")
            if not self.current:
                # Another title took the provider connection; the bytes this
                # reader waits for will not come.
                reader.waiting = False
                raise UpstreamError(503, "another title took the provider connection")
            if not requested:
                requested = True
                reader.waiting = True
                self._replan()
            await self._changed.wait(5)

    def read(self, reader: Reader, n: int) -> bytes:
        self.last_read = time.time()
        data = os.pread(self._open(), n, reader.pos)
        reader.pos += len(data)
        if reader.probe_until is not None and reader.pos >= reader.probe_until:
            # It read on like playback does, e.g. after a seek to the credits.
            reader.probe_until = None
        if reader.probe_until is None:
            self.play_pos = reader.pos
        if not self.downloading and self._next_fetch() is not None:
            self._kick()
        return data

    # --- downloader -----------------------------------------------------------

    def _kick(self) -> None:
        if self._deleted:
            return
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name=f"vod {self.key}")
        self._wake.set()

    def _replan(self) -> None:
        """Stop a download the decision no longer wants, e.g. for a reader that
        now waits elsewhere, without waiting for its next chunk."""
        pos = self.write_pos
        if self._fetch_task and pos is not None and (self._asking or self._next_fetch(pos) != pos):
            self._fetch_task.cancel()
        self._kick()

    async def _run(self) -> None:
        connection = self.cache.connection
        while True:
            if self._offset_asks and not self.current:
                # Asked for content that is no longer being watched.
                self._drop_offset_asks()
            if self._next_fetch() is None and not self._offset_asks:
                self.state = self._idle_state()
                if self.size is None:
                    # Nobody will fetch the headers now; let waiting requests go.
                    self._ready.set()
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), 60)
                except TimeoutError:
                    if self._next_fetch() is None and not self._offset_asks:
                        self.state = self._idle_state()
                        return
                continue
            self.state = "starting"
            try:
                await connection.acquire(self, self.label, foreground=self._want_foreground)
            except Revoked:
                # Another title is being watched now; _next_fetch says so too.
                self._want_foreground = False
                continue
            self._want_foreground = False
            self._preempted = False
            try:
                await self._download_while_wanted()
            finally:
                self.write_pos = None
                try:
                    # A download for a waiting reader ends before the next
                    # budget check in _fetch; check here so a cap is lifted
                    # once played bytes are gone.
                    self.trim_played()
                    self._save_meta()
                    self.cache.enforce_budget(self)
                finally:
                    connection.release(self)

    async def _interruptible(self, step: Awaitable[None]) -> bool:
        """Run a step of the download that preempt() and _replan() can cut
        short, including the waits between attempts, so the connection is
        not held while nothing is downloaded. False when it was cut short."""
        self._fetch_task = asyncio.ensure_future(step)
        try:
            await self._fetch_task
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                raise
            return False
        finally:
            self._fetch_task = None
        return True

    async def _download_while_wanted(self) -> None:
        failures = 0
        while not self._preempted:
            if ask := self._next_ask():
                # No fetch runs now; _replan must not take the question
                # for one and cut it short.
                self.write_pos = None
                # Cut short, the question stays asked: it is asked again
                # when the connection is back, or dropped when the copy is
                # no longer watched.
                await self._interruptible(self._offset_step(*ask))
                continue
            target = self._next_fetch()
            if target is None:
                return
            try:
                if await self._interruptible(self._fetch(target)):
                    failures = 0
            except VpnDown:
                self.state = "vpn_down"
                await self._interruptible(self.cache.upstream.wait_allowed())
            except (aiohttp.ClientError, TimeoutError, OSError, UpstreamError) as exc:
                if self.stale:
                    # The file changed; the next request starts a fresh copy.
                    return
                if self.size is not None and target >= self.size:
                    # Asking for more of a catch-up programme failed; what
                    # is on disk is still good.
                    log.info("%s: could not ask for more (%s)", self.label, exc)
                    self._growth_checked(grew=None)
                    continue
                failures += 1
                self.last_error = str(exc) or type(exc).__name__
                log.warning("%s: download failed (%s), attempt %d", self.label, self.last_error, failures)
                status = exc.status if isinstance(exc, UpstreamError) else 502
                if status in FATAL_STATUSES or failures >= MAX_FAILURES:
                    self.error = exc if isinstance(exc, UpstreamError) else UpstreamError(502, self.last_error)
                    self._ready.set()
                    self._changed.notify()
                    return
                self.state = "retrying"
                await self._interruptible(asyncio.sleep(min(2**failures, 20)))

    async def _fetch(self, start: int) -> None:
        if self.kind == "timeshift":
            await self._provider_pause()
        growth_check = self.size is not None and start >= self.size
        # Only checks on the timer count towards giving up on growth.
        timed = growth_check and not self._growth_asked
        if growth_check:
            self._growth_asked = False
            self._size_checked = time.time()
        try:
            await self._fetch_from(start, growth_check, timed)
        finally:
            if growth_check:
                self._asked_at = asyncio.get_running_loop().time()

    async def _fetch_from(self, start: int, growth_check: bool, timed: bool) -> None:
        assert self._upstream_path is not None
        upstream = self.cache.upstream
        headers = dict(self._headers, Range=f"bytes={start}-")
        async with await upstream.get(upstream.url(self._upstream_path), headers) as resp:
            if growth_check and resp.status != 206:
                # Nothing past the end (416), an answer that tells nothing,
                # such as the whole file (200), or the programme gone: keep
                # the copy. Busy is no answer at all.
                ended = resp.status in (200, 416) or resp.status in FATAL_STATUSES
                self._growth_checked(grew=False if ended and timed else None)
                return
            if resp.status == 416:
                self._mark_stale("provider rejected the byte range")
            if resp.status not in (200, 206):
                raise UpstreamError(resp.status)
            offset, total = _parse_content_range(resp) if resp.status == 206 else (0, None)
            if total:
                self._size_checked = time.time()
            if not total:
                # Without byte ranges and a known size a seek would mean
                # downloading again from the start: relay instead.
                if self.size is not None:
                    self._mark_stale("provider no longer serves byte ranges")
                log.info("%s: the provider serves no byte ranges; relaying it instead", self.label)
                self.uncacheable = True
                self._ready.set()
                return
            if self.size is None:
                self._init_file(total, resp.headers.get("Content-Type"))
            elif total > self.size and self.kind == "timeshift":
                # A programme still on air grows while it is recorded.
                self._grow(total)
            elif growth_check and total == self.size:
                self._growth_checked(grew=False if timed else None)
                return
            elif total != self.size:
                self._mark_stale(f"size changed from {self.size} to {total}")
            pos = offset
            self.write_pos = pos
            self.state = "downloading"
            log.info("%s: downloading from %d", self.label, pos)
            clock = TsClock() if self.kind == "timeshift" and not self.measured_rate else None
            sampled = 0
            async for chunk in resp.content.iter_chunked(CHUNK):
                if clock is not None:
                    clock.feed(chunk)
                    sampled += len(chunk)
                    if clock.seconds >= RATE_SAMPLE_SECONDS:
                        self.measured_rate = sampled / clock.seconds
                        clock = None
                pwrite_all(self._open(), chunk, pos)
                self.ranges.add(pos, pos + len(chunk))
                pos += len(chunk)
                self.write_pos = pos
                self.rate.add(len(chunk))
                self._changed.notify()
                self._unsaved += len(chunk)
                if self._unsaved >= META_SAVE_BYTES:
                    self.trim_played()
                    self._save_meta()
                    self.cache.enforce_budget(self)
                if self._asking or self._next_fetch(pos) != pos:
                    return
            if pos == offset:
                raise UpstreamError(502, "provider sent no data")

    def _mark_stale(self, why: str) -> None:
        """Stop serving this copy; the next request starts a fresh one."""
        log.warning("%s: %s; dropping the cached copy", self.label, why)
        self.stale = True
        self.error = UpstreamError(502, f"the file changed at the provider ({why})")
        self._ready.set()
        self._changed.notify()
        raise self.error

    # --- disk -------------------------------------------------------------------

    def trim_played(self) -> None:
        """Punch out what lies well behind every viewer, keeping the file's
        first and last bytes where containers keep headers and indexes."""
        if self.size is None or self._deleted:
            return
        positions = [r.pos for r in self.readers if r.probe_until is None] or [self.play_pos]
        keep_from = min(positions) - int(self.keep_behind_seconds * self.byte_rate)
        end = min(keep_from, self.size - KEEP_EDGE_BYTES)
        if end <= KEEP_EDGE_BYTES:
            return
        if self._punch_unsupported:
            return
        played = self.ranges.remove(KEEP_EDGE_BYTES, end)
        if not played:
            return
        # Record the bytes as gone before they are, so metadata found after a
        # crash never claims bytes that were freed.
        if not self._save_meta():
            for start, stop in played:
                self.ranges.add(start, stop)
            return
        for i, (start, stop) in enumerate(played):
            try:
                punch_hole(self._open(), start, stop - start)
            except OSError as exc:
                log.warning("%s: could not free disk space (%s); keeping played data", self.label, exc)
                self._punch_unsupported = True
                for kept_start, kept_stop in played[i:]:
                    self.ranges.add(kept_start, kept_stop)
                self._save_meta()
                return

    def free_unrecorded(self) -> None:
        """Give back disk blocks the metadata does not account for, such as
        bytes written after the last save before a crash."""
        assert self.size is not None
        try:
            fd = os.open(self.path, os.O_RDWR)
        except OSError:
            return
        try:
            for start, stop in self.ranges.missing(0, self.size):
                punch_hole(fd, start, stop - start)
        except OSError as exc:
            log.warning("%s: could not free unrecorded data (%s)", self.label, exc)
        finally:
            os.close(fd)

    def _grow(self, size: int) -> None:
        log.info("%s: grew from %d to %d bytes", self.label, self.size, size)
        os.ftruncate(self._open(), size)
        self.size = size
        self._grew_at = time.time()
        self._save_meta()
        self._growth_checked(grew=True)

    def _growth_checked(self, *, grew: bool | None) -> None:
        """grew None: an answer that does not count, either way."""
        if grew:
            self._without_growth = 0
        elif grew is not None:
            self._without_growth += 1
        self.growth_checks += 1
        self._changed.notify()

    def _init_file(self, size: int, content_type: str | None) -> None:
        self.size = size
        if content_type and "html" not in content_type and "json" not in content_type:
            self.content_type = content_type.split(";")[0]
        else:
            self.content_type = _guess_type(self.ext)
        with open(self.path, "wb") as fh:
            fh.truncate(size)
        self._save_meta()
        self._ready.set()
        self.cache.enforce_budget(self)

    def _open(self) -> int:
        if self._fd is None:
            self._fd = os.open(self.path, os.O_RDWR)
        return self._fd

    def _save_meta(self) -> bool:
        """Write the metadata; False when it could not be saved."""
        self._unsaved = 0
        if self.size is None or self._deleted:
            return False
        meta = {
            "kind": self.kind,
            "stream_id": self.stream_id,
            "ext": self.ext,
            "size": self.size,
            "duration": self._duration,
            "content_type": self.content_type,
            "ranges": self.ranges.to_list(),
            "play_pos": self.play_pos,
            "last_read": self.last_read,
            "measured_rate": self.measured_rate,
            "offsets": self.offsets,
        }
        tmp = self.meta_path.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps(meta))
            tmp.replace(self.meta_path)
        except OSError as exc:
            log.warning("%s: could not save metadata (%s)", self.label, exc)
            return False
        return True

    @classmethod
    def load(cls, cache: VodCache, meta_path: Path) -> VodFile | None:
        try:
            meta = json.loads(meta_path.read_text())
            vf = cls(cache, meta["kind"], meta["stream_id"], meta["ext"])
            if not vf.path.exists() or vf.path.stat().st_size != meta["size"]:
                return None
            vf.size = int(meta["size"])
            vf.duration = meta.get("duration")
            vf.content_type = meta["content_type"]
            if not meta.get("supports_range", True):
                # Cached before such titles were relayed instead.
                return None
            vf.ranges = RangeSet(meta["ranges"])
            vf.play_pos = int(meta.get("play_pos", 0))
            vf.measured_rate = meta.get("measured_rate")
            vf.offsets = {int(k): v for k, v in meta.get("offsets", {}).items()}
            vf.last_read = float(meta.get("last_read", time.time()))
            vf.state = "complete" if vf.complete else "stopped"
            return vf
        except (OSError, ValueError, KeyError, TypeError):
            return None

    def delete(self) -> None:
        self._deleted = True
        self._drop_offset_asks()
        # A reader still open must not find bytes here; a new copy of the
        # title may be written at the same path.
        self.ranges = RangeSet()
        self._changed.notify()
        if self._task:
            self._task.cancel()
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None
        for path in (self.path, self.meta_path):
            path.unlink(missing_ok=True)


class VodCache:
    def __init__(
        self,
        settings: Settings,
        upstream: Upstream,
        connection: ProviderConnection,
        tunables: Tunables,
    ) -> None:
        self.settings = settings
        self.upstream = upstream
        self.connection = connection
        self.tunables = tunables
        self.dir = settings.data_dir / "vod"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.files: dict[str, VodFile] = {}
        for meta_path in self.dir.glob("*.json"):
            vf = VodFile.load(self, meta_path)
            if vf:
                vf.free_unrecorded()
                self.files[vf.key] = vf
            else:
                meta_path.unlink(missing_ok=True)
        known = {vf.path.name for vf in self.files.values()} | {
            vf.meta_path.name for vf in self.files.values()
        }
        for path in self.dir.iterdir():
            if path.name not in known:
                path.unlink(missing_ok=True)

    def get(self, kind: str, stream_id: str, ext: str) -> VodFile:
        key = f"{kind}_{stream_id}"
        vf = self.files.get(key)
        if vf is None or vf.ext != ext or vf.stale:
            if vf is not None:
                self.remove(vf)
            vf = VodFile(self, kind, stream_id, ext)
            self.files[key] = vf
        return vf

    def remove(self, vf: VodFile) -> None:
        vf.delete()
        self.files.pop(vf.key, None)

    def used_bytes(self) -> int:
        return sum(vf.downloaded for vf in self.files.values())

    def disk_free(self) -> int:
        try:
            return shutil.disk_usage(self.dir).free
        except OSError:
            return 0

    def enforce_budget(self, active: VodFile) -> None:
        """Evict least recently read titles until the cache fits its budget."""
        budget = self.settings.vod_cache_bytes
        candidates = sorted(
            (vf for vf in self.files.values() if vf is not active and not vf.readers and not vf.downloading),
            key=lambda vf: vf.last_read,
        )
        while self.used_bytes() > budget and candidates:
            victim = candidates.pop(0)
            log.info("evicting %s to stay within the cache budget", victim.label)
            self.remove(victim)
        active.capped = self.used_bytes() > budget

    def wake_current(self) -> None:
        """Let the title being watched refill, e.g. after the buffer setting grew."""
        for vf in self.files.values():
            if vf.current:
                vf._kick()

    def housekeeping(self) -> None:
        cutoff = time.time() - self.settings.vod_keep_seconds
        for vf in list(self.files.values()):
            if vf.downloading:
                # Trims as it downloads.
                continue
            if not vf.readers and not vf.current and vf.last_read < cutoff:
                log.info("removing %s, not watched for a while", vf.label)
                self.remove(vf)
            else:
                vf.trim_played()
        for vf in list(self.files.values()):
            if vf.current and vf.capped and not vf.downloading:
                # Played bytes are gone; refill before the TV runs dry.
                self.enforce_budget(vf)
                if not vf.capped:
                    vf._kick()

    async def run_housekeeping(self) -> None:
        while True:
            await asyncio.sleep(60)
            self.housekeeping()

    def shutdown(self) -> None:
        for vf in self.files.values():
            if vf._task:
                vf._task.cancel()
            vf._save_meta()


def _parse_content_range(resp: aiohttp.ClientResponse) -> tuple[int, int | None]:
    """(offset of the first byte in a 206 body, total size or None)."""
    match = re.match(r"bytes (\d+)-\d+/(\d+|\*)", resp.headers.get("Content-Range", ""))
    if not match:
        raise UpstreamError(502, "bad Content-Range from provider")
    total = None if match.group(2) == "*" else int(match.group(2))
    return int(match.group(1)), total


def _guess_type(ext: str) -> str:
    return {
        "mp4": "video/mp4",
        "m4v": "video/mp4",
        "mkv": "video/x-matroska",
        "avi": "video/x-msvideo",
        "ts": "video/mp2t",
        "mov": "video/quicktime",
        "webm": "video/webm",
    }.get(ext.lower(), "application/octet-stream")
