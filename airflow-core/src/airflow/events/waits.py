# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Parking a task instance until an event arrives, and resuming it.

A task instance in state ``awaiting_event`` has an ``event_wait`` row. It is resumed with the
earliest event of the wait's ``source`` and ``type`` whose keys satisfy the wait's ``match`` and
that was received after the wait's ``match_after``. Three callers look for that event: the
Execution API when the task parks (``find_matching_event``), the scheduler sweep that reads newly
stored events (``find_wait_matches`` and ``resume_matched_waits``) and the scheduler sweep that
handles timeouts (``expire_event_waits``).

No function here commits. All of them lock the task instance before they write its ``event_wait``
row, and none locks an event.

The lookup when a task parks reads every stored event its wait can match. The sweep relies on
that: it reads the events of a (source, type) pair in the order of ``received_at`` and ``id``,
from the time the oldest wait of the pair parked, and remembers per pair how far it has read
(``EventReadingState``).

``received_at`` is taken when an event is registered, not when its transaction commits, so an
event can become visible after a later one was read. The same holds for a wait and the events its
park-time lookup could see. A scan therefore starts ``WATERMARK_OVERLAP`` before the point it
would otherwise start from, until a scan that read the events up to that point has found it twice
the overlap old when it started (``EventReadingState.get_scan_start``). This is complete as long
as the largest difference between two clocks of the API servers and schedulers, the time the
transaction that stores an event takes to commit, the time the transaction that parks a task takes
to commit and the time one scan of a pair takes stay within ``WATERMARK_OVERLAP`` in total: a scan
loads the waits of its pair once and compares them with the pages it reads after that, and it can
last as long as the call of ``find_wait_matches`` it is part of. Outside these bounds a wait can
miss an event. The lookup when a timeout passes does not lift them. It reads the events
received after ``max(match_after, created_at - WATERMARK_OVERLAP)`` of the wait, or after the
overlap before the event the sweep read last for the pair when that is later. An event received
before that point is not found, and only a wait with a timeout gets the lookup.

A scheduler that runs the sweep handles the timeout of a wait only once the sweep has read the
pair of the wait to its end, so that this lookup reads the overlap and what was stored since.
After a scheduler restart, while the sweep is behind on a pair, and until the next run of the
sweep when no run has read the pair yet, a timeout is therefore handled later, but no later than
``TIMEOUT_DEFERRAL_LIMIT`` after it passed: the timeout of a wait must not depend on the sweep
for good. The lookup of a timeout handled at that limit reads whatever the sweep has not read of
the events received since the task parked, and without the sweep it reads all of them.
"""

from __future__ import annotations

import time
from bisect import bisect_left
from collections import defaultdict, deque
from datetime import timedelta
from typing import TYPE_CHECKING, Any, NamedTuple

import structlog
from sqlalchemy import func, or_, select
from sqlalchemy.orm import joinedload, lazyload

from airflow._shared.timezones import timezone
from airflow.events.matching import match_keys
from airflow.models.dagrun import DagRun
from airflow.models.event import Event, EventWait
from airflow.models.taskinstance import TaskInstance
from airflow.models.trigger import TRIGGER_FAIL_REPR, handle_event_submit
from airflow.triggers.base import TriggerEvent
from airflow.utils.helpers import chunks
from airflow.utils.sqlalchemy import JsonContains, get_dialect_name, with_row_locks
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
    from datetime import datetime
    from uuid import UUID

    from sqlalchemy import Row
    from sqlalchemy.orm import Session

    from airflow.utils.sqlalchemy import Select

log = structlog.get_logger(__name__)

WATERMARK_OVERLAP = timedelta(seconds=60)
EVENT_PAGE_SIZE = 500
RESOLVE_CHUNK_SIZE = 100
# One payload can be as large as ``[events] max_payload_size``, so the events that the task
# instances of a chunk resume with are not loaded all at once.
RESUME_EVENT_BATCH_SIZE = 10
EVENT_PAGES_PER_TICK = 20
# The sweeps run inside the scheduler loop, where nothing else happens and no heartbeat is sent
# until they return. Each bounded step of a sweep (reading events, resuming tasks, handling
# timeouts) stops after this many seconds and leaves the rest to the next run. An internal safety
# bound, not behaviour to tune.
SWEEP_TIME_BUDGET = 1.0
# Seconds between two log lines saying that reading events ran out of ``SWEEP_TIME_BUDGET``, and
# between two saying that timeouts were left for later.
BACKLOG_LOG_INTERVAL = 60.0
# How long after it passed a timeout is left for later because the sweep has not read the
# (source, type) pair of its wait to the end. A sweep that fails or never catches up on a pair
# must not keep the tasks that wait for it from timing out.
TIMEOUT_DEFERRAL_LIMIT = timedelta(minutes=5)
# One call that handles timeouts looks at this many times its limit of timed-out task instances,
# the most overdue first; those left for later stay among them.
TIMEOUT_WINDOW_FACTOR = 10
# The lookup when a task parks runs inside the request that parks it, with the row of the task
# instance locked. One that takes longer than this many seconds is logged.
SLOW_LOOKUP_SECONDS = 1.0


class EventPosition(NamedTuple):
    """Where an event stands in the order events are read in: by ``received_at``, then by ``id``."""

    received_at: datetime
    id: int


class WaitMatch(NamedTuple):
    """An unresolved wait and the event it is to be resumed with."""

    ti_id: UUID
    event_id: int
    received_at: datetime
    source: str
    type: str

    @property
    def pair(self) -> tuple[str, str]:
        return self.source, self.type

    @property
    def position(self) -> EventPosition:
        return EventPosition(self.received_at, self.event_id)


class ResumedWaits(NamedTuple):
    """
    The task instances that ``resume_matched_waits`` applied a match to.

    ``unresumable`` holds those that ``handle_event_submit`` could not resume and routed to
    ``__fail__``. Their match is applied too: no later call can do better.
    """

    resumed: set[UUID]
    unresumable: set[UUID]


class EventReadingState:
    """
    How far one reader has read the events of the (source, type) pairs it follows.

    The reader keeps it in memory and never stores it: a scheduler has one for as long as it
    runs, and ``dag.test()`` one for its polling loop. A reader that starts without one reads
    every pair again from the earliest event it can need.
    """

    def __init__(self) -> None:
        self._positions: dict[tuple[str, str], EventPosition] = {}
        # Up to where a pair needs no overlap any more, see ``settle_position``.
        self._settled_positions: dict[tuple[str, str], EventPosition] = {}
        self._pairs_read_to_end: set[tuple[str, str]] = set()
        self._rotation_start: tuple[str, str] | None = None
        self._backlog_logged_at: float | None = None
        self._deferral_logged_at: float | None = None

    def copy(self) -> EventReadingState:
        """Return a state that can be changed and thrown away without changing this one."""
        state = EventReadingState()
        state._positions = dict(self._positions)
        state._settled_positions = dict(self._settled_positions)
        state._pairs_read_to_end = set(self._pairs_read_to_end)
        state._rotation_start = self._rotation_start
        state._backlog_logged_at = self._backlog_logged_at
        state._deferral_logged_at = self._deferral_logged_at
        return state

    def get_position(self, pair: tuple[str, str]) -> EventPosition | None:
        """Return the last event of ``pair`` that was read, if any was."""
        return self._positions.get(pair)

    def get_scan_start(self, pair: tuple[str, str], *, not_before: datetime) -> datetime | EventPosition:
        """
        Return where the next scan of ``pair`` starts, as ``iter_event_pages`` takes it.

        The scan starts ``WATERMARK_OVERLAP`` before the last event read, because an event
        received before that one, or a wait that needs one, can have become visible since. Once
        ``settle_position`` has settled the last event read, the scan starts right after it, and
        finds nothing when no event was stored since.

        :param not_before: Events received at or before this time are never needed. A pair
            that was not read yet, or not beyond this time, starts here.
        """
        position = self._positions.get(pair)
        if position is None or position.received_at < not_before:
            return not_before
        if self._settled_positions.get(pair) == position:
            return position
        return max(position.received_at - WATERMARK_OVERLAP, not_before)

    def advance(self, pair: tuple[str, str], position: EventPosition) -> None:
        """Record that ``pair`` was read up to ``position``, unless it was read further already."""
        current = self._positions.get(pair)
        if current is None or position > current:
            self._positions[pair] = position

    def settle_position(self, pair: tuple[str, str], *, scan_started_at: datetime) -> None:
        """
        Settle the last event read of ``pair`` if a scan that has read up to it started late enough.

        The caller's scan has read every event from where it started up to that event, whether
        it goes on from there or stops. The event is settled when it was twice
        ``WATERMARK_OVERLAP`` old already when the scan started. Under the bounds the module
        docstring states, no event received at or before it and no wait that needs one could
        still appear at that time, and the scan has compared them all. The age of the event
        alone does not tell that: the reader may not have run since shortly after it read the
        event. Neither does a scan that stopped inside the overlap, before it got back to the
        event.

        One overlap would do under those bounds. The second is a margin for a transaction that
        takes longer than they allow: a settled event is where the reader stops reading the
        overlap.

        :param scan_started_at: The time, as ``timezone.utcnow`` gives it, at which the scan
            started.
        """
        position = self._positions.get(pair)
        if position is not None and position.received_at < scan_started_at - 2 * WATERMARK_OVERLAP:
            self._settled_positions[pair] = position

    def mark_read_to_end(self, pair: tuple[str, str], *, scan_started_at: datetime) -> None:
        """
        Record that a scan of ``pair`` reached the end of the stored events.

        Such a scan has read up to the last event read, which ``settle_position`` is told.

        :param scan_started_at: The time, as ``timezone.utcnow`` gives it, at which the scan
            started.
        """
        self._pairs_read_to_end.add(pair)
        self.settle_position(pair, scan_started_at=scan_started_at)

    def mark_behind(self, pair: tuple[str, str]) -> None:
        """Record that a scan of ``pair`` stopped before the end of the stored events."""
        self._pairs_read_to_end.discard(pair)

    def is_read_to_end(self, pair: tuple[str, str]) -> bool:
        """
        Tell whether the last scan of ``pair`` reached the end of the stored events.

        It did not when the pair was never scanned, when its last scan was cut short, and when
        the pair was moved back since.
        """
        return pair in self._pairs_read_to_end

    def move_back_before(self, pair: tuple[str, str], position: EventPosition) -> None:
        """
        Make the next scan of ``pair`` read the event at ``position`` again, and every later one.

        The caller does this for an event that it read and did not act on, so the pair no longer
        counts as read to its end. The event itself is not looked at, so it can have been deleted
        since. Where the events before it were settled, the next scan starts with this event;
        otherwise it reads the overlap before it as well.
        """
        self._pairs_read_to_end.discard(pair)
        before = EventPosition(position.received_at, position.id - 1)
        current = self._positions.get(pair)
        if current is not None and before < current:
            self._positions[pair] = before
            settled = self._settled_positions.get(pair)
            if settled is not None and before < settled:
                self._settled_positions[pair] = before

    def retain(self, pairs: Collection[tuple[str, str]]) -> None:
        """Forget every pair that is not in ``pairs``."""
        for pair in self._positions.keys() - pairs:
            del self._positions[pair]
        for pair in self._settled_positions.keys() - pairs:
            del self._settled_positions[pair]
        self._pairs_read_to_end.intersection_update(pairs)

    def rotate(self, pairs: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
        """
        Return ``pairs`` in the order one call reads them in.

        Every call starts with the pair after the one the previous call started with and wraps
        around, unless the previous call named another pair with ``set_rotation_start``, so a
        call that runs out of time does not leave out the same pairs every time.
        """
        # Sorted here and not by the database: the rotation compares pairs in Python, and a
        # database collation can order them differently.
        ordered = sorted(pairs)
        if not ordered:
            return ordered
        start = 0
        if self._rotation_start is not None:
            start = bisect_left(ordered, self._rotation_start) % len(ordered)
        self._rotation_start = ordered[(start + 1) % len(ordered)]
        return ordered[start:] + ordered[:start]

    def set_rotation_start(self, pair: tuple[str, str]) -> None:
        """
        Make the next call of ``rotate`` start with ``pair``.

        A reader that ran out of time names the pair it stopped at, so that the next call
        continues there. A pair that is no longer among those of the next call is replaced by
        the one after it.
        """
        self._rotation_start = pair

    def is_backlog_log_due(self) -> bool:
        """Tell whether ``BACKLOG_LOG_INTERVAL`` has passed since ``mark_backlog_logged``."""
        return (
            self._backlog_logged_at is None
            or time.monotonic() - self._backlog_logged_at >= BACKLOG_LOG_INTERVAL
        )

    def mark_backlog_logged(self) -> None:
        """Start the interval in which ``is_backlog_log_due`` says no."""
        self._backlog_logged_at = time.monotonic()

    def is_deferral_log_due(self) -> bool:
        """Tell whether ``BACKLOG_LOG_INTERVAL`` has passed since ``mark_deferral_logged``."""
        return (
            self._deferral_logged_at is None
            or time.monotonic() - self._deferral_logged_at >= BACKLOG_LOG_INTERVAL
        )

    def mark_deferral_logged(self) -> None:
        """Start the interval in which ``is_deferral_log_due`` says no."""
        self._deferral_logged_at = time.monotonic()


def build_resume_payload(event: Event) -> dict[str, Any]:
    """Build what a task resumed by ``event`` receives as its ``event`` argument."""
    return {
        "id": event.id,
        "source": event.source,
        "type": event.type,
        "keys": event.keys,
        "payload": event.payload,
        "occurred_at": event.occurred_at,
        "received_at": event.received_at,
    }


def build_timeout_payload() -> dict[str, str]:
    """Build what a task receives as its ``event`` argument when its wait timed out."""
    return {
        "error": "The wait for an event timed out before a matching event was received.",
        "error_type": "timeout",
    }


def _get_match_after(previous: EventWait | None, dag_run: DagRun, *, session: Session) -> datetime:
    """
    Return the time after which an event must be received to satisfy a wait that starts now.

    The first wait of an attempt starts from the run's ``run_after``. A later wait of the same
    attempt continues after the event that resolved the previous one, so successive waits consume
    successive events. When the previous wait timed out, or the event that resolved it has been
    deleted since, the previous bound is kept: it never moves back to ``run_after``, and no event
    the previous wait had not consumed is skipped.
    """
    if previous is None:
        return dag_run.run_after
    if previous.resolved_at is not None and previous.event_id is not None:
        received_at = session.scalar(select(Event.received_at).where(Event.id == previous.event_id))
        if received_at is not None:
            return received_at
    return previous.match_after


def upsert_event_wait(
    *,
    task_instance: TaskInstance,
    dag_run: DagRun,
    source: str,
    type: str,
    match: dict[str, str],
    session: Session,
) -> EventWait:
    """
    Store what ``task_instance`` waits for, replacing the wait of an earlier park of the same attempt.

    The caller holds the row lock of the task instance.
    """
    wait = session.get(
        EventWait,
        task_instance.id,
        options=[lazyload(EventWait.task_instance)],
        populate_existing=True,
    )
    match_after = _get_match_after(wait, dag_run, session=session)
    if wait is None:
        wait = EventWait(ti_id=task_instance.id)
        session.add(wait)
    wait.source = source
    wait.type = type
    wait.match = dict(match)
    wait.match_after = match_after
    wait.created_at = timezone.utcnow()
    wait.event_id = None
    wait.resolved_at = None
    session.flush()
    return wait


def _select_event_page(
    source: str,
    type: str,
    *,
    after: datetime | EventPosition,
    keys_contain: Mapping[str, str] | None,
    limit: int,
) -> Select[int, dict, datetime]:
    """
    Select the next page of the events of one (source, type) pair, oldest first, without payloads.

    A payload can be as large as ``[events] max_payload_size`` and matching needs the keys only.
    """
    query = select(Event.id, Event.keys, Event.received_at).where(Event.source == source, Event.type == type)
    if isinstance(after, EventPosition):
        # Not a row value comparison, which MySQL does not turn into a range scan of the
        # (source, type, received_at) index.
        query = query.where(
            Event.received_at >= after.received_at,
            or_(Event.received_at > after.received_at, Event.id > after.id),
        )
    else:
        query = query.where(Event.received_at > after)
    if keys_contain:
        query = query.where(JsonContains(Event.keys, dict(keys_contain)))
    return query.order_by(Event.received_at, Event.id).limit(limit)


def iter_event_pages(
    source: str,
    type: str,
    *,
    received_after: datetime | EventPosition,
    session: Session,
    keys_contain: Mapping[str, str] | None = None,
) -> Iterator[Sequence[Row[*tuple[int, dict, datetime]]]]:  # type: ignore[type-arg]
    """
    Read the events of one (source, type) pair, oldest first, a page at a time.

    :param received_after: A time selects the events received after it. A position selects the
        events that follow it in reading order, so that an event received at the same time is
        read only when its ``id`` is higher.
    :param keys_contain: Let the database leave out the events whose keys do not hold these
        entries. A page is then one event: the database stops at the first event it finds
        instead of reading on to fill a page.
    """
    page_size = 1 if keys_contain else EVENT_PAGE_SIZE
    after = received_after
    while True:
        page = session.execute(
            _select_event_page(source, type, after=after, keys_contain=keys_contain, limit=page_size)
        ).all()
        if page:
            yield page
        if len(page) < page_size:
            return
        after = EventPosition(page[-1].received_at, page[-1].id)


def _get_keys_to_filter_in_sql(match: Mapping[str, Any], *, session: Session) -> Mapping[str, Any] | None:
    """
    Return the ``match`` of a wait if the database can leave out the events that do not satisfy it.

    PostgreSQL and MySQL compare JSON strings exactly, as ``match_keys`` does, so their filter
    never leaves out an event that ``match_keys`` accepts. A ``match`` that expects anything but
    strings is satisfied by no event, and is left to ``match_keys`` as well.
    """
    if (
        match
        and get_dialect_name(session) in ("postgresql", "mysql")
        and all(isinstance(expected, str) for expected in match.values())
    ):
        return match
    return None


def _find_earliest_match(
    wait: EventWait, *, received_after: datetime, session: Session
) -> tuple[Event | None, int]:
    """Return the earliest event received after a time that satisfies ``wait``, and the pages read."""
    pages_read = 0
    for page in iter_event_pages(
        wait.source,
        wait.type,
        received_after=received_after,
        session=session,
        keys_contain=_get_keys_to_filter_in_sql(wait.match, session=session),
    ):
        pages_read += 1
        for event_id, keys, _ in page:
            # The event can be deleted by the retention sweep between the two reads.
            if match_keys(wait.match, keys) and (event := session.get(Event, event_id)) is not None:
                return event, pages_read
    return None, pages_read


def find_matching_event(wait: EventWait, *, session: Session) -> Event | None:
    """
    Return the earliest stored event that satisfies ``wait``, if there is one.

    Looks at every event of the wait's source and type received after its ``match_after``, and
    is not cut short: the sweep never reads the events stored before a task parked. The time it
    takes grows with the number of those events. On PostgreSQL and MySQL the database compares
    the keys, so one query passes over the events and returns the first candidate, or none. On
    SQLite the events are read in pages and compared here. A lookup that took longer than
    ``SLOW_LOOKUP_SECONDS`` or read more than ``EVENT_PAGES_PER_TICK`` pages is logged; where
    the database compares the keys a page is one event, so only the time tells.
    """
    started = time.monotonic()
    event, pages_read = _find_earliest_match(wait, received_after=wait.match_after, session=session)
    duration = time.monotonic() - started
    if duration > SLOW_LOOKUP_SECONDS or pages_read > EVENT_PAGES_PER_TICK:
        log.warning(
            "Starting to wait for an event took long or read many stored events",
            ti_id=str(wait.ti_id),
            source=wait.source,
            type=wait.type,
            received_after=wait.match_after,
            duration=round(duration, 3),
            pages_read=pages_read,
        )
    return event


def resume_with_event(
    wait: EventWait, event: Event, *, task_instance: TaskInstance, session: Session
) -> None:
    """
    Resolve ``wait`` with ``event`` and schedule its task instance to resume with the event.

    The caller holds the row lock of the task instance.
    """
    wait.event_id = event.id
    wait.resolved_at = timezone.utcnow()
    handle_event_submit(
        TriggerEvent(build_resume_payload(event)), task_instance=task_instance, session=session
    )


def resume_with_timeout(*, task_instance: TaskInstance, session: Session) -> None:
    """
    Schedule a task instance whose wait timed out to resume with the timeout error.

    Its wait stays unresolved. The caller holds the row lock of the task instance.
    """
    handle_event_submit(TriggerEvent(build_timeout_payload()), task_instance=task_instance, session=session)


def _select_from_unresolved_waits(*columns: Any, dag_run_id: int | None) -> Select:
    """
    Select columns of the waits that can still be resolved.

    The task instance is joined as an ORM entity, which restricts it to live attempts: the wait
    of an archived attempt stays unresolved for good.
    """
    query = (
        select(*columns)
        .join(TaskInstance, TaskInstance.id == EventWait.ti_id)
        .where(TaskInstance.state == TaskInstanceState.AWAITING_EVENT, EventWait.resolved_at.is_(None))
    )
    if dag_run_id is not None:
        query = query.join(TaskInstance.dag_run).where(DagRun.id == dag_run_id)
    return query


class _UnresolvedWaits:
    """
    The unresolved waits of one (source, type) pair, arranged for looking them up by event.

    A pair can have thousands of waits that differ only in the values they expect, so comparing
    every event to every wait does not scale. Waits are grouped by the key names of their
    ``match`` and then by the values they expect, which is the comparison ``match_keys`` makes.
    Each group is sorted with the lowest ``match_after`` last: the waits an event satisfies are
    then at the end of the group and are removed as they are returned.
    """

    def __init__(self, waits: Iterable[tuple[UUID, Mapping[str, Any], datetime]]) -> None:
        self._groups: dict[tuple[str, ...], dict[tuple[str | None, ...], list[tuple[datetime, UUID]]]] = {}
        for ti_id, match, match_after in waits:
            # Event keys are strings, so a wait expecting anything else is satisfied by no event.
            if not all(isinstance(expected, str) for expected in match.values()):
                continue
            names = tuple(sorted(match))
            expected_values = tuple(match[name] for name in names)
            self._groups.setdefault(names, {}).setdefault(expected_values, []).append((match_after, ti_id))
        for waits_by_values in self._groups.values():
            for group in waits_by_values.values():
                group.sort(key=lambda wait: wait[0], reverse=True)

    def pop_satisfied_by(self, keys: Mapping[str, str], received_at: datetime) -> Iterator[UUID]:
        """Remove and return the task instance ids of the waits an event satisfies."""
        for names, waits_by_values in self._groups.items():
            group = waits_by_values.get(tuple(keys.get(name) for name in names))
            while group and group[-1][0] < received_at:
                yield group.pop()[1]


def _iter_pair_matches(
    pair: tuple[str, str],
    *,
    state: EventReadingState,
    not_before: datetime,
    dag_run_id: int | None,
    session: Session,
) -> Iterator[tuple[list[WaitMatch], bool, bool]]:
    """
    Read the events of one pair a page per step, and move ``state`` on after every page.

    A scan that reaches the end of the stored events says so to ``state``. So does one that has
    read up to the last event read, after every page: the caller can stop it there.

    :return: For each page, the waits its events satisfy, whether the page counts against
        ``EVENT_PAGES_PER_TICK``, and whether it is the last one.
    """
    source, type = pair
    scan_started_at = timezone.utcnow()
    read_before = state.get_position(pair)
    waits: _UnresolvedWaits | None = None
    for page in iter_event_pages(
        source, type, received_after=state.get_scan_start(pair, not_before=not_before), session=session
    ):
        # Loaded once and kept for the whole call: a wait that an event has satisfied must not be
        # offered to a later event.
        if waits is None:
            waits = _UnresolvedWaits(
                session.execute(
                    _select_from_unresolved_waits(
                        EventWait.ti_id, EventWait.match, EventWait.match_after, dag_run_id=dag_run_id
                    ).where(EventWait.source == source, EventWait.type == type)
                ).tuples()
            )
        matches = [
            WaitMatch(ti_id, event_id, received_at, source, type)
            for event_id, keys, received_at in page
            for ti_id in waits.pop_satisfied_by(keys, received_at)
        ]
        last_read = EventPosition(page[-1].received_at, page[-1].id)
        state.advance(pair, last_read)
        # A page inside the overlap was read before. Counting it could use up every page on
        # events already read, and the scan of a busy pair would never get past them.
        is_counted = read_before is None or last_read > read_before
        is_last = len(page) < EVENT_PAGE_SIZE
        if is_last:
            # The caller does not come back after the last page.
            state.mark_read_to_end(pair, scan_started_at=scan_started_at)
        elif read_before is None or last_read >= read_before:
            state.settle_position(pair, scan_started_at=scan_started_at)
        yield matches, is_counted, is_last
    # No event at all, or none after a page that was full.
    state.mark_read_to_end(pair, scan_started_at=scan_started_at)


def find_wait_matches(
    *,
    session: Session,
    state: EventReadingState,
    dag_run_id: int | None = None,
) -> list[WaitMatch]:
    """
    Find the unresolved waits that an event stored since the previous call satisfies.

    Reads only; nothing is locked or changed in the database. ``state`` is the caller's memory of
    how far the events of each (source, type) pair have been read. It is updated in place: a
    pair moves on with every page read, and pairs nothing waits for any more are dropped. For
    every returned match that it does not apply, the caller moves the pair back with
    ``EventReadingState.move_back_before``.

    Every pair gets ``EVENT_PAGES_PER_TICK`` pages of events not read before. The pairs that
    have more to read then continue in turn until ``SWEEP_TIME_BUDGET`` is used up. A pair that
    is far behind therefore catches up as fast as the budget allows and does not hold up the
    others; every pair with an old wait is behind after a scheduler restart, because it is read
    again from the time that wait parked. The time is checked before every page, once the call
    has read a page of events not read before or a pair to its end: a call that could stop
    inside the overlap of its first pair would never get past it.

    A call that ran out of time is continued by the next call, which starts with the pair this
    one stopped at, or with the pair after it when that is the pair this call started with. A
    call that read everything is followed by one that starts one pair further.

    A pair without new events costs one query that returns no row, once a scan that started
    when the last event read was twice ``WATERMARK_OVERLAP`` old has read up to that event.
    Until then, which includes the first call after that event became that old, every call
    reads the overlap again and loads the unresolved waits of the pair with it. A scan that is
    cut short settles what it has read in the same way, so a pair that catches up on old events
    does not read an overlap twice.

    ``state`` also learns which pairs the call read to the end of the stored events, and which
    it started and left unfinished (``EventReadingState.is_read_to_end``).

    :param state: Where the scan of each pair starts, see ``EventReadingState.get_scan_start``.
        A pair starts no earlier than the overlap before its oldest wait parked: the lookup at
        park time has seen what was stored before.
    :param dag_run_id: Only look at the waits of this Dag run.
    """
    oldest_park_by_pair = {
        (source, type): oldest_park
        for source, type, oldest_park in session.execute(
            _select_from_unresolved_waits(
                EventWait.source, EventWait.type, func.min(EventWait.created_at), dag_run_id=dag_run_id
            ).group_by(EventWait.source, EventWait.type)
        )
    }
    state.retain(oldest_park_by_pair)
    order = state.rotate(oldest_park_by_pair)
    scans = deque(
        (
            pair,
            _iter_pair_matches(
                pair,
                state=state,
                not_before=oldest_park_by_pair[pair] - WATERMARK_OVERLAP,
                dag_run_id=dag_run_id,
                session=session,
            ),
        )
        for pair in order
    )
    matches: list[WaitMatch] = []
    started: set[tuple[str, str]] = set()
    deadline = time.monotonic() + SWEEP_TIME_BUDGET
    may_stop = is_out_of_time = False
    while scans and not is_out_of_time:
        pair, scan = scans.popleft()
        pages_left = EVENT_PAGES_PER_TICK
        while pages_left:
            if may_stop and time.monotonic() >= deadline:
                is_out_of_time = True
                break
            started.add(pair)
            page_matches, is_counted, is_last = next(scan, ([], False, True))
            matches.extend(page_matches)
            may_stop = may_stop or is_counted or is_last
            if is_last:
                break
            pages_left -= is_counted
        else:
            scans.append((pair, scan))
            continue
        if is_out_of_time:
            scans.appendleft((pair, scan))
    # Not the pair this call started with: it had the pages that are read whatever the time, and
    # a pair that needs more than the time allows would keep every call from the others.
    if scans and scans[0][0] != order[0]:
        state.set_rotation_start(scans[0][0])
    for pair, _ in scans:
        if pair in started:
            state.mark_behind(pair)
    if scans and state.is_backlog_log_due():
        num_behind = sum(1 for pair, _ in scans if pair in started)
        log.info(
            "Reading events for waiting tasks used up its time budget; the next runs continue",
            pairs_not_read=len(scans) - num_behind,
            pairs_not_read_to_the_end=num_behind,
            pairs=len(oldest_park_by_pair),
        )
        state.mark_backlog_logged()
    return matches


def _is_satisfied_by(wait: EventWait, event: Event) -> bool:
    return (
        event.source == wait.source
        and event.type == wait.type
        and event.received_at > wait.match_after
        and match_keys(wait.match, event.keys)
    )


def resume_matched_waits(matches: Sequence[WaitMatch], *, session: Session) -> ResumedWaits:
    """
    Resume the task instances of ``matches`` that still wait, each with its matched event.

    A match is left out when the task instance is locked by another transaction, is no longer in
    state ``awaiting_event``, when its wait was resolved or replaced since the match was found, or
    when the event has been deleted. The caller reads those events again on its next run.

    :return: The ids of the task instances that were resumed, and of those that could not be
        resumed and were routed to fail instead.
    """
    result = ResumedWaits(set(), set())
    event_id_by_ti_id = {match.ti_id: match.event_id for match in matches}
    if not event_id_by_ti_id:
        return result
    query = (
        select(TaskInstance)
        .where(
            TaskInstance.id.in_(event_id_by_ti_id),
            TaskInstance.state == TaskInstanceState.AWAITING_EVENT,
        )
        .options(joinedload(TaskInstance.event_wait))
        .execution_options(populate_existing=True)
    )
    # Lock only the task instance rows, so that the lock is not applied to the nullable side of
    # the outer join; a row another scheduler holds is being resumed by it.
    task_instances = session.scalars(
        with_row_locks(query, of=TaskInstance, skip_locked=True, session=session)
    ).all()
    waiting_by_event_id: dict[int, list[TaskInstance]] = defaultdict(list)
    for ti in task_instances:
        if ti.event_wait is not None and ti.event_wait.resolved_at is None:
            waiting_by_event_id[event_id_by_ti_id[ti.id]].append(ti)
    for event_ids in chunks(list(waiting_by_event_id), RESUME_EVENT_BATCH_SIZE):
        for event in session.scalars(select(Event).where(Event.id.in_(event_ids))).all():
            for ti in waiting_by_event_id[event.id]:
                # The task can have resumed and parked again, with another wait, since the match
                # was found.
                if not _is_satisfied_by(ti.event_wait, event):
                    continue
                resume_with_event(ti.event_wait, event, task_instance=ti, session=session)
                # ``handle_event_submit`` routes a task instance it cannot resume to ``__fail__``.
                if ti.next_method == TRIGGER_FAIL_REPR:
                    result.unresumable.add(ti.id)
                else:
                    result.resumed.add(ti.id)
        # Every resumed task instance holds a copy of its event's payload in ``next_kwargs``.
        # Written and dropped here, a chunk never holds more than the copies of one batch.
        session.flush()
        for event_id in event_ids:
            for ti in waiting_by_event_id[event_id]:
                session.expire(ti, ["next_kwargs"])
    return result


def expire_event_waits(
    *,
    session: Session,
    limit: int = 100,
    dag_run_id: int | None = None,
    state: EventReadingState | None = None,
) -> tuple[int, int, int]:
    """
    Resume the task instances in state ``awaiting_event`` whose timeout has passed.

    A task instance is resumed with a matching event if one was stored in the meantime, and with
    the timeout error otherwise, so that its operator fails it on a worker and retries, callbacks
    and listeners behave as for any failed task.

    At most ``limit`` task instances are handled per call. No further one is started once the
    call has taken ``SWEEP_TIME_BUDGET``; the rest is left to the next call, and is not locked
    by this one. The time counts once a task instance was handled, or once ``limit`` of them
    could not be locked because another transaction holds them or they no longer wait. The last
    look for an event of one task instance is not interrupted.

    A call reads the ``TIMEOUT_WINDOW_FACTOR * limit`` task instances whose timeout passed longest
    ago with one query and goes through them in that order, those equally overdue by id. It keeps
    nothing for the next call. A task instance whose timeout passed longer than
    ``TIMEOUT_DEFERRAL_LIMIT`` ago, which is never left for later, is therefore always ahead of
    those that can be.

    :param dag_run_id: Only handle the task instances of this Dag run.
    :param state: The reading state of the sweep that resumes waiting tasks, if that sweep runs
        in this process. A task instance is then handled only once the sweep has read the source
        and type of its wait to the end of the stored events
        (``EventReadingState.is_read_to_end``). Until then it stays in ``awaiting_event`` for a
        later call: it is not locked and not counted, also not against ``limit``. It is one of
        the ``TIMEOUT_WINDOW_FACTOR * limit`` that the call reads, though: when that many are
        left for later at once, a task instance less overdue than they is not looked at until
        enough of them were handled, which starts no later than ``TIMEOUT_DEFERRAL_LIMIT`` after
        their timeout passed. A timeout is therefore handled later after a scheduler restart,
        while the sweep is behind, and when no run of the sweep has read the source and type
        yet. It is not left for longer than ``TIMEOUT_DEFERRAL_LIMIT`` after it passed: from
        then on the task instance is handled whatever the sweep has read, and that is logged as
        a warning. How many of the task instances that the call read were left for later is
        logged at most once every ``BACKLOG_LOG_INTERVAL`` seconds. The last look for an event
        starts ``WATERMARK_OVERLAP`` before the event the sweep read last for that source and
        type, because the sweep has compared the earlier events with the wait: it reads the
        overlap and what was stored since. Without a state nothing is left for later, and the
        look reads every event of the source and type received since the overlap before the task
        parked, however many there are. The state of a sweep that does not run only delays every
        timeout by ``TIMEOUT_DEFERRAL_LIMIT``; do not pass it.
    :return: How many task instances were resumed with an event, how many with the timeout error,
        and how many could not be resumed and were routed to fail instead.
    """
    now = timezone.utcnow()
    timed_out = (
        TaskInstance.state == TaskInstanceState.AWAITING_EVENT,
        TaskInstance.trigger_timeout < now,
    )
    # An outer join: a task instance without a wait times out as well, and has no source and type.
    candidates = (
        select(
            TaskInstance.id,
            (TaskInstance.trigger_timeout < now - TIMEOUT_DEFERRAL_LIMIT).label("is_long_overdue"),
            EventWait.source,
            EventWait.type,
            EventWait.resolved_at,
        )
        .outerjoin(EventWait, EventWait.ti_id == TaskInstance.id)
        .where(*timed_out)
        # Not by the id: ordered by the primary key, the database can walk that key through every
        # finished task instance instead of filtering by state.
        .order_by(TaskInstance.trigger_timeout, TaskInstance.id)
        .limit(TIMEOUT_WINDOW_FACTOR * limit)
    )
    if dag_run_id is not None:
        candidates = candidates.join(TaskInstance.dag_run).where(DagRun.id == dag_run_id)
    num_resolved = num_timed_out = num_unresumable = 0
    num_left_for_later = num_not_left_any_longer = num_not_locked = 0
    deadline = time.monotonic() + SWEEP_TIME_BUDGET
    for ti_id, is_long_overdue, source, type, resolved_at in session.execute(candidates).all():
        # Not before one was handled: a call that only met a few rows locked elsewhere has done
        # nothing. Each of them costs a query, though, and the window can hold many times ``limit``.
        may_stop = num_resolved or num_timed_out or num_unresumable or num_not_locked >= limit
        if may_stop and time.monotonic() >= deadline:
            break
        is_pair_behind = (
            state is not None
            and source is not None
            and resolved_at is None
            and not state.is_read_to_end((source, type))
        )
        if is_pair_behind and not is_long_overdue:
            num_left_for_later += 1
            continue
        # Locked one at a time, so that a look for an event that takes long does not hold the
        # rows of task instances this call may not get to. The conditions are checked again under
        # the lock; a row another transaction holds is skipped.
        ti = session.scalars(
            with_row_locks(
                select(TaskInstance)
                .where(TaskInstance.id == ti_id, *timed_out)
                .options(joinedload(TaskInstance.event_wait))
                .execution_options(populate_existing=True),
                of=TaskInstance,
                skip_locked=True,
                session=session,
            )
        ).one_or_none()
        if ti is None:
            num_not_locked += 1
            continue
        num_not_left_any_longer += is_pair_behind
        wait = ti.event_wait
        event = None
        if wait is not None and wait.resolved_at is None:
            # The lookup at park time has seen what was stored before the task parked.
            received_after = max(wait.match_after, wait.created_at - WATERMARK_OVERLAP)
            if state is not None and (position := state.get_position((wait.source, wait.type))) is not None:
                received_after = max(received_after, position.received_at - WATERMARK_OVERLAP)
            event, _ = _find_earliest_match(wait, received_after=received_after, session=session)
        if wait is not None and event is not None:
            resume_with_event(wait, event, task_instance=ti, session=session)
        else:
            resume_with_timeout(task_instance=ti, session=session)
        # ``handle_event_submit`` routes a task instance it cannot resume to ``__fail__``.
        if ti.next_method == TRIGGER_FAIL_REPR:
            num_unresumable += 1
        elif event is not None:
            num_resolved += 1
        else:
            num_timed_out += 1
        if num_resolved + num_timed_out + num_unresumable >= limit:
            break
    session.flush()
    if num_not_left_any_longer:
        log.warning(
            "Handled timeouts of waiting tasks without the events of their source and type read to the end",
            task_instances=num_not_left_any_longer,
            overdue_seconds=TIMEOUT_DEFERRAL_LIMIT.total_seconds(),
        )
    if state is not None and num_left_for_later and state.is_deferral_log_due():
        log.info(
            "Left timeouts of waiting tasks for later; the events of their source and type are not "
            "read to the end",
            task_instances=num_left_for_later,
            limit_seconds=TIMEOUT_DEFERRAL_LIMIT.total_seconds(),
        )
        state.mark_deferral_logged()
    return num_resolved, num_timed_out, num_unresumable
