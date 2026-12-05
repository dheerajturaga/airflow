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
from __future__ import annotations

import heapq
import itertools
import math
import random
import re
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any, NamedTuple
from unittest import mock
from uuid import UUID

import pytest
import time_machine
from sqlalchemy import delete, event as sa_event, false, inspect as sa_inspect, select
from sqlalchemy.dialects import mysql, postgresql

from airflow.api_fastapi.execution_api.datamodels.taskinstance import EventDagRunReference
from airflow.events.matching import match_keys
from airflow.events.validation import validate_event_content
from airflow.events.waits import (
    SLOW_LOOKUP_SECONDS,
    SWEEP_TIME_BUDGET,
    TIMEOUT_DEFERRAL_LIMIT,
    TIMEOUT_WINDOW_FACTOR,
    WATERMARK_OVERLAP,
    EventPosition,
    EventReadingState,
    ResumedWaits,
    WaitMatch,
    _select_event_page,
    build_resume_payload,
    build_timeout_payload,
    expire_event_waits,
    find_matching_event,
    find_wait_matches,
    iter_event_pages,
    resume_matched_waits,
    resume_with_event,
    resume_with_timeout,
    upsert_event_wait,
)
from airflow.models.event import Event, EventWait
from airflow.models.taskinstance import TaskInstance
from airflow.models.trigger import handle_event_submit
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.serde import deserialize
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import with_row_locks
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.asserts import count_queries
from tests_common.test_utils.db import clear_db_dags, clear_db_events, clear_db_runs

pytestmark = pytest.mark.db_test

SOURCE = "github"
TYPE = "check_suite.completed"
PAIR = (SOURCE, TYPE)
RUN_AFTER = datetime(2026, 11, 19, 10, 0, tzinfo=UTC)
PARKED_AT = datetime(2026, 11, 19, 12, 0, tzinfo=UTC)
NOW = datetime(2026, 11, 19, 13, 0, tzinfo=UTC)
FROM_RUN = {"__type": "from_run", "key": "pr_number"}

ParkTask = Callable[..., TaskInstance]


@pytest.fixture(autouse=True)
def clear_db():
    clear_db_events()
    clear_db_runs()
    clear_db_dags()
    yield
    clear_db_events()
    clear_db_runs()
    clear_db_dags()


@pytest.fixture
def park_task(dag_maker, session) -> ParkTask:
    """Return a function that parks the task instance of a new Dag run in ``awaiting_event``."""
    with dag_maker(dag_id="event_waiter", session=session):
        EmptyOperator(task_id="wait")
    run_numbers = itertools.count()

    def _park_task(
        *,
        match: dict | None = None,
        match_after: datetime = RUN_AFTER,
        created_at: datetime = PARKED_AT,
        source: str = SOURCE,
        type: str = TYPE,
        timeout_at: datetime | None = None,
        with_wait: bool = True,
    ) -> TaskInstance:
        run = dag_maker.create_dagrun(
            run_id=f"run-{next(run_numbers)}", logical_date=None, run_after=RUN_AFTER, session=session
        )
        ti = run.get_task_instance("wait", session=session)
        ti.state = TaskInstanceState.AWAITING_EVENT
        ti.next_method = "execute_complete"
        ti.next_kwargs = {"attempt": 1}
        ti.trigger_timeout = timeout_at
        if with_wait:
            session.add(
                EventWait(
                    ti_id=ti.id,
                    source=source,
                    type=type,
                    match=match or {},
                    match_after=match_after,
                    created_at=created_at,
                )
            )
        session.flush()
        return ti

    return _park_task


class _SweepClock:
    """Stands in for ``time.monotonic``: the test sets ``now``, and every reading adds ``step``."""

    def __init__(self) -> None:
        self.now = 0.0
        self.step = 0.0

    def read(self) -> float:
        now = self.now
        self.now += self.step
        return now


@pytest.fixture
def sweep_clock() -> Iterator[_SweepClock]:
    """Replace the clock that the time budget of a sweep is measured with by one the test moves."""
    clock = _SweepClock()
    with mock.patch("airflow.events.waits.time", autospec=True) as mock_time:
        mock_time.monotonic.side_effect = clock.read
        yield clock


_dedup_keys = itertools.count()


def _add_event(
    session,
    received_at: datetime,
    *,
    keys: dict | None = None,
    source: str = SOURCE,
    type: str = TYPE,
    payload: dict | None = None,
    event_id: int | None = None,
) -> Event:
    event = Event(
        id=event_id,
        source=source,
        type=type,
        dedup_key=f"delivery-{next(_dedup_keys)}",
        keys=keys or {},
        payload=payload or {},
        received_at=received_at,
    )
    session.add(event)
    session.flush()
    return event


def _match(ti: TaskInstance, event: Event) -> WaitMatch:
    return WaitMatch(ti.id, event.id, event.received_at, event.source, event.type)


def _position(event: Event) -> EventPosition:
    return EventPosition(event.received_at, event.id)


def _get_id_text(ti: TaskInstance) -> str:
    return str(ti.id)


def _get_wait(session, ti: TaskInstance) -> EventWait:
    wait = session.get(EventWait, ti.id)
    session.refresh(wait)
    return wait


def _get_resume_event(session, ti: TaskInstance) -> Any:
    session.refresh(ti)
    assert ti.next_kwargs is not None
    return deserialize(ti.next_kwargs["event"])


def _resolve_wait_in_another_session(ti: TaskInstance, event: Event) -> None:
    with create_session(scoped=False) as other_session:
        wait = other_session.get(EventWait, ti.id)
        assert wait is not None
        wait.event_id = event.id
        wait.resolved_at = event.received_at


@contextmanager
def _record_statements(session) -> Iterator[list[str]]:
    """Collect the SQL statements sent to the session's engine while the block runs."""
    engine = session.get_bind()
    statements: list[str] = []

    def _record_statement(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(" ".join(statement.split()))

    sa_event.listen(engine, "before_cursor_execute", _record_statement)
    try:
        yield statements
    finally:
        sa_event.remove(engine, "before_cursor_execute", _record_statement)


def _find_statements_reading_payloads(statements: list[str]) -> list[str]:
    return [statement for statement in statements if "payload" in statement]


class TestPayloads:
    def test_resume_payload_has_the_shape_of_a_triggering_event(self, session):
        occurred_at = RUN_AFTER - timedelta(minutes=5)
        event = _add_event(session, PARKED_AT, keys={"pr_number": "42"}, payload={"conclusion": "success"})
        event.occurred_at = occurred_at
        session.flush()

        payload = build_resume_payload(event)

        assert payload == {
            "id": event.id,
            "source": SOURCE,
            "type": TYPE,
            "keys": {"pr_number": "42"},
            "payload": {"conclusion": "success"},
            "occurred_at": occurred_at,
            "received_at": PARKED_AT,
        }
        assert set(payload) == set(EventDagRunReference.model_fields)
        assert EventDagRunReference.model_validate(payload).received_at == PARKED_AT

    def test_timeout_payload_is_an_error_of_type_timeout(self):
        assert build_timeout_payload() == {
            "error": "The wait for an event timed out before a matching event was received.",
            "error_type": "timeout",
        }


class TestUpsertEventWait:
    @time_machine.travel(NOW, tick=False)
    def test_first_wait_of_an_attempt_starts_from_the_run_after_of_its_run(self, park_task, session):
        ti = park_task(with_wait=False)

        wait = upsert_event_wait(
            task_instance=ti,
            dag_run=ti.dag_run,
            source=SOURCE,
            type=TYPE,
            match={"pr_number": "42"},
            session=session,
        )

        session.expire_all()
        stored = session.scalars(select(EventWait)).one()
        assert stored is wait
        assert (
            stored.ti_id,
            stored.source,
            stored.type,
            stored.match,
            stored.match_after,
            stored.created_at,
            stored.event_id,
            stored.resolved_at,
        ) == (ti.id, SOURCE, TYPE, {"pr_number": "42"}, RUN_AFTER, NOW, None, None)

    @pytest.mark.parametrize(
        "previous_wait",
        [
            pytest.param("resolved", id="continues-after-the-event-that-resolved-the-previous-wait"),
            pytest.param("resolved-event-deleted", id="keeps-the-previous-bound-when-that-event-is-gone"),
            pytest.param("timed-out", id="keeps-the-previous-bound-after-a-timeout"),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    def test_a_later_wait_of_the_same_attempt_replaces_the_row_and_never_starts_over(
        self, park_task, session, previous_wait
    ):
        previous_match_after = RUN_AFTER + timedelta(minutes=30)
        ti = park_task(match={"pr_number": "42"}, match_after=previous_match_after)
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "42"})
        previous = _get_wait(session, ti)
        if previous_wait != "timed-out":
            previous.event_id = event.id
            previous.resolved_at = PARKED_AT + timedelta(minutes=2)
            session.flush()
        if previous_wait == "resolved-event-deleted":
            session.execute(delete(Event).where(Event.id == event.id))
            previous.event_id = None
            session.flush()

        wait = upsert_event_wait(
            task_instance=ti,
            dag_run=ti.dag_run,
            source=SOURCE,
            type="pull_request.closed",
            match={"repo": "apache/airflow"},
            session=session,
        )

        session.expire_all()
        stored = session.scalars(select(EventWait)).one()
        assert stored is wait
        assert (stored.type, stored.match, stored.created_at, stored.event_id, stored.resolved_at) == (
            "pull_request.closed",
            {"repo": "apache/airflow"},
            NOW,
            None,
            None,
        )
        assert stored.match_after == (
            event.received_at if previous_wait == "resolved" else previous_match_after
        )

    def test_previous_wait_is_read_from_the_database_not_from_the_session(self, park_task, session):
        ti = park_task(match_after=RUN_AFTER)
        event = _add_event(session, PARKED_AT + timedelta(minutes=1))
        # Held, so that the session keeps the wait as it was before another session resolved it.
        held = _get_wait(session, ti)
        session.commit()
        _resolve_wait_in_another_session(ti, event)

        wait = upsert_event_wait(
            task_instance=ti, dag_run=ti.dag_run, source=SOURCE, type=TYPE, match={}, session=session
        )

        assert wait is held
        assert wait.match_after == event.received_at

    @time_machine.travel(NOW, tick=False)
    def test_a_retried_attempt_starts_over_and_the_archived_attempt_keeps_its_wait(self, park_task, session):
        ti = park_task(match_after=RUN_AFTER + timedelta(minutes=30))
        archived_id = ti.id
        successor = ti.prepare_db_for_next_try(session)

        wait = upsert_event_wait(
            task_instance=successor,
            dag_run=successor.dag_run,
            source=SOURCE,
            type=TYPE,
            match={},
            session=session,
        )

        assert successor.id != archived_id
        assert (wait.ti_id, wait.match_after) == (successor.id, RUN_AFTER)
        assert session.get(EventWait, archived_id).match_after == RUN_AFTER + timedelta(minutes=30)


class TestFindMatchingEvent:
    def test_earliest_matching_event_wins(self, park_task, session):
        ti = park_task(match={"pr_number": "42"})
        _add_event(session, PARKED_AT + timedelta(minutes=3), keys={"pr_number": "42"})
        # Stored later than the others but received first, and before a twin with a higher id.
        earliest = _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "42"})
        _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "42"})
        _add_event(session, PARKED_AT, keys={"pr_number": "7"})

        assert find_matching_event(_get_wait(session, ti), session=session) is earliest

    @pytest.mark.parametrize(
        ("received_at", "event_fields"),
        [
            pytest.param(PARKED_AT, {"keys": {"pr_number": "7"}}, id="other-key-value"),
            pytest.param(PARKED_AT, {"keys": {"repo": "apache/airflow"}}, id="key-missing"),
            pytest.param(PARKED_AT, {"keys": {"pr_number": "42"}, "source": "gitlab"}, id="other-source"),
            pytest.param(PARKED_AT, {"keys": {"pr_number": "42"}, "type": "push"}, id="other-type"),
            pytest.param(RUN_AFTER, {"keys": {"pr_number": "42"}}, id="received-at-the-bound"),
            pytest.param(
                RUN_AFTER - timedelta(seconds=1),
                {"keys": {"pr_number": "42"}},
                id="received-before-the-bound",
            ),
        ],
    )
    def test_event_that_does_not_satisfy_the_wait_is_not_returned(
        self, park_task, session, received_at, event_fields
    ):
        ti = park_task(match={"pr_number": "42"}, match_after=RUN_AFTER)
        _add_event(session, received_at, **event_fields)

        assert find_matching_event(_get_wait(session, ti), session=session) is None

    @pytest.mark.parametrize(
        "match",
        [
            pytest.param({"repo": "apache/airflow"}, id="one-entry"),
            pytest.param({"repo": "apache/airflow", "pr_number": "42"}, id="two-entries"),
            pytest.param({"pr.number": 'a"b\\c'}, id="name-and-value-with-json-syntax"),
            pytest.param({"owner": "Zo\u00eb \u2603 \U0001f389"}, id="non-ascii"),
            pytest.param({"repo": " apache/airflow "}, id="value-with-spaces-around"),
            pytest.param({"repo": ""}, id="empty-value"),
        ],
    )
    def test_event_whose_keys_hold_the_match_among_others_is_found(self, park_task, session, match):
        ti = park_task(match=match)
        _add_event(session, PARKED_AT, keys={"unrelated": "x"})
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), keys={**match, "unrelated": "x"})

        assert find_matching_event(_get_wait(session, ti), session=session) is event

    @pytest.mark.parametrize(
        ("match", "keys"),
        [
            pytest.param({"repo": "apache/airflow"}, {"repo": "Apache/Airflow"}, id="value-in-other-case"),
            pytest.param({"repo": "apache/airflow"}, {"Repo": "apache/airflow"}, id="name-in-other-case"),
            pytest.param({"repo": "apache/airflow"}, {"repo": "apache/airflow "}, id="key-ends-in-a-space"),
            pytest.param({"repo": "apache/airflow "}, {"repo": "apache/airflow"}, id="match-ends-in-a-space"),
            pytest.param({"repo": "apache/airflow"}, {"repo": "apache/airflow-site"}, id="key-is-longer"),
            pytest.param({"repo": "apache/airflow-site"}, {"repo": "apache/airflow"}, id="match-is-longer"),
        ],
    )
    def test_keys_are_compared_exactly(self, park_task, session, match, keys):
        ti = park_task(match=match)
        _add_event(session, PARKED_AT, keys=keys)
        exact = _add_event(session, PARKED_AT + timedelta(minutes=1), keys=match)

        assert find_matching_event(_get_wait(session, ti), session=session) is exact

    @pytest.mark.parametrize(
        ("dialect", "predicate", "parameters"),
        [
            # The driver is named: ``postgresql.dialect()`` is psycopg2 with SQLAlchemy 2.0 and
            # psycopg with 2.1, and psycopg renders the type of a bind behind it.
            pytest.param(
                postgresql.psycopg2.dialect(),
                "CAST(event.keys AS JSONB) @> CAST(%(param_1)s AS JSONB)",
                {"param_1": '{"pr_number": "42"}'},
                id="postgresql-psycopg2",
            ),
            pytest.param(
                postgresql.psycopg.dialect(),
                "CAST(event.keys AS JSONB) @> CAST(%(param_1)s::VARCHAR AS JSONB)",
                {"param_1": '{"pr_number": "42"}'},
                id="postgresql-psycopg",
            ),
            pytest.param(
                mysql.dialect(),
                "JSON_CONTAINS(event.`keys`, %s) = %s",
                {"param_1": '{"pr_number": "42"}', "JSON_CONTAINS_1": 1},
                id="mysql",
            ),
        ],
    )
    def test_statement_that_lets_the_database_compare_the_keys(self, dialect, predicate, parameters):
        statement = _select_event_page(
            SOURCE, TYPE, after=RUN_AFTER, keys_contain={"pr_number": "42"}, limit=1
        ).compile(dialect=dialect)

        assert f" AND {predicate} ORDER BY event.received_at, event.id LIMIT " in " ".join(
            str(statement).split()
        )
        assert parameters.items() <= statement.params.items()

    @pytest.mark.parametrize(
        ("dialect_name", "match", "is_filtered"),
        [
            pytest.param("postgresql", {"pr_number": "42"}, True, id="postgresql"),
            pytest.param("mysql", {"pr_number": "42"}, True, id="mysql"),
            pytest.param("sqlite", {"pr_number": "42"}, False, id="sqlite"),
            pytest.param("postgresql", {}, False, id="empty-match"),
            # Satisfied by no event; a database could compare a number with a key differently.
            pytest.param("postgresql", {"pr_number": 42}, False, id="match-that-is-not-a-string"),
        ],
    )
    @mock.patch("airflow.events.waits.iter_event_pages", autospec=True, return_value=iter(()))
    @mock.patch("airflow.events.waits.get_dialect_name", autospec=True)
    def test_only_postgresql_and_mysql_compare_the_keys_of_a_match_of_strings(
        self, get_dialect_name, iter_event_pages, park_task, session, dialect_name, match, is_filtered
    ):
        get_dialect_name.return_value = dialect_name
        ti = park_task(match=match)

        assert find_matching_event(_get_wait(session, ti), session=session) is None

        iter_event_pages.assert_called_once_with(
            SOURCE,
            TYPE,
            received_after=RUN_AFTER,
            session=session,
            keys_contain=match if is_filtered else None,
        )

    @pytest.mark.backend("postgres", "mysql")
    def test_database_that_compares_the_keys_stops_at_the_first_event_it_finds(self, park_task, session):
        ti = park_task(match={"pr_number": "42"})
        for offset in range(1, 4):
            _add_event(session, PARKED_AT + timedelta(seconds=offset), keys={"pr_number": "7"})
        matching = _add_event(
            session, PARKED_AT + timedelta(seconds=4), keys={"pr_number": "42", "repo": "apache/airflow"}
        )
        _add_event(session, PARKED_AT + timedelta(seconds=5), keys={"pr_number": "42"})
        wait = _get_wait(session, ti)
        session.expire_all()

        with count_queries() as queries:
            found = find_matching_event(wait, session=session)

        assert found.id == matching.id
        # The wait, the one event the database picked, and that event with its payload.
        assert sum(queries.values()) == 3

    def test_pages_of_events_that_the_database_compared_hold_one_event(self, session):
        _add_event(session, PARKED_AT, keys={"pr_number": "7"})
        matching = [
            _add_event(session, PARKED_AT + timedelta(seconds=offset), keys={"pr_number": "42"})
            for offset in (1, 2)
        ]

        pages = list(
            iter_event_pages(
                SOURCE, TYPE, received_after=RUN_AFTER, session=session, keys_contain={"pr_number": "42"}
            )
        )

        assert [[row.id for row in page] for page in pages] == [[event.id] for event in matching]

    # The two tests below read page after page, which is what a database that does not compare
    # the keys itself does.
    @mock.patch("airflow.events.waits.get_dialect_name", autospec=True, return_value="sqlite")
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    def test_reads_page_after_page_until_an_event_matches(self, _, park_task, session):
        ti = park_task(match={"pr_number": "42"})
        # Three events share a timestamp, so one page ends between events that only their id orders.
        for offset in (1, 2, 2, 2, 3):
            _add_event(session, PARKED_AT + timedelta(seconds=offset), keys={"pr_number": "7"})
        matching = _add_event(session, PARKED_AT + timedelta(seconds=4), keys={"pr_number": "42"})
        wait = _get_wait(session, ti)
        session.expire_all()

        with count_queries() as queries, _record_statements(session) as statements:
            found = find_matching_event(wait, session=session)

        assert found.id == matching.id
        # The wait, three pages of two events, and the matching event itself.
        assert sum(queries.values()) == 5
        # Payloads can be large: only the event the task resumes with is loaded with its payload.
        assert len(_find_statements_reading_payloads(statements)) == 1

    @mock.patch("airflow.events.waits.get_dialect_name", autospec=True, return_value="sqlite")
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    def test_reads_every_page_without_payloads_when_no_event_matches(self, _, park_task, session):
        ti = park_task(match={"pr_number": "42"})
        for offset in range(4):
            _add_event(session, PARKED_AT + timedelta(seconds=offset), keys={"pr_number": "7"})
        wait = _get_wait(session, ti)

        with count_queries() as queries, _record_statements(session) as statements:
            found = find_matching_event(wait, session=session)

        assert found is None
        # Two full pages and the empty one that ends the scan.
        assert sum(queries.values()) == 3
        assert _find_statements_reading_payloads(statements) == []

    @mock.patch("airflow.events.waits.iter_event_pages", autospec=True)
    def test_skips_an_event_deleted_while_the_page_was_read(self, iter_event_pages, park_task, session):
        ti = park_task()
        stored = _add_event(session, PARKED_AT)
        iter_event_pages.return_value = iter(
            [[(stored.id + 1000, {}, PARKED_AT), (stored.id, {}, PARKED_AT + timedelta(seconds=1))]]
        )

        assert find_matching_event(_get_wait(session, ti), session=session) is stored

    @pytest.mark.parametrize(
        ("num_events", "duration", "pages_read", "is_warned"),
        [
            pytest.param(4, 0.0, 2, False, id="as-many-pages-as-a-sweep-reads"),
            pytest.param(5, 0.0, 3, True, id="more-pages"),
            pytest.param(1, SLOW_LOOKUP_SECONDS, 1, False, id="as-long-as-a-lookup-may-take"),
            # Where the database compares the keys, a lookup that passes over many events reads
            # one page at most, so only the time shows it.
            pytest.param(1, SLOW_LOOKUP_SECONDS + 0.5, 1, True, id="longer"),
        ],
    )
    @mock.patch("airflow.events.waits.get_dialect_name", autospec=True, return_value="sqlite")
    @mock.patch("airflow.events.waits.EVENT_PAGES_PER_TICK", 2)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    def test_warns_when_it_took_long_or_read_more_pages_than_a_sweep_reads_per_call(
        self, _, park_task, session, sweep_clock, caplog, num_events, duration, pages_read, is_warned
    ):
        ti = park_task(match={"pr_number": "42"})
        for offset in range(num_events):
            _add_event(session, PARKED_AT + timedelta(seconds=offset), keys={"pr_number": "7"})
        wait = _get_wait(session, ti)
        # The clock is read once before the lookup and once after it.
        sweep_clock.step = duration

        assert find_matching_event(wait, session=session) is None

        warning = {
            "event": "Starting to wait for an event took long or read many stored events",
            "log_level": "warning",
            "ti_id": str(ti.id),
            "source": SOURCE,
            "type": TYPE,
            "received_after": RUN_AFTER,
            "duration": duration,
            "pages_read": pages_read,
        }
        assert (warning in caplog) is is_warned


class TestEventReadingState:
    LAST_READ = EventPosition(PARKED_AT + timedelta(minutes=10), 7)
    LONG_AFTER_LAST_READ = LAST_READ.received_at + timedelta(hours=1)

    @pytest.mark.parametrize(
        ("position", "read_to_end_after", "not_before", "expected"),
        [
            pytest.param(None, None, PARKED_AT, PARKED_AT, id="pair-not-read-yet"),
            pytest.param(None, timedelta(hours=1), PARKED_AT, PARKED_AT, id="pair-read-and-without-events"),
            pytest.param(
                LAST_READ,
                None,
                PARKED_AT,
                LAST_READ.received_at - WATERMARK_OVERLAP,
                id="an-overlap-before-the-last-event-read-however-old-that-is",
            ),
            pytest.param(
                LAST_READ,
                None,
                LAST_READ.received_at - timedelta(seconds=10),
                LAST_READ.received_at - timedelta(seconds=10),
                id="never-before-the-earliest-event-needed",
            ),
            pytest.param(
                LAST_READ,
                2 * WATERMARK_OVERLAP,
                PARKED_AT,
                LAST_READ.received_at - WATERMARK_OVERLAP,
                id="read-to-the-end-when-the-last-event-read-was-two-overlaps-old",
            ),
            pytest.param(
                LAST_READ,
                2 * WATERMARK_OVERLAP + timedelta(microseconds=1),
                PARKED_AT,
                LAST_READ,
                id="read-to-the-end-when-the-last-event-read-was-older-than-two-overlaps",
            ),
            pytest.param(
                LAST_READ,
                timedelta(hours=1),
                LAST_READ.received_at + timedelta(seconds=1),
                LAST_READ.received_at + timedelta(seconds=1),
                id="last-event-read-is-settled-and-not-needed-any-more",
            ),
        ],
    )
    @time_machine.travel(LONG_AFTER_LAST_READ, tick=False)
    def test_scan_start(self, position, read_to_end_after, not_before, expected):
        state = EventReadingState()
        if position is not None:
            state.advance(PAIR, position)
        if read_to_end_after is not None:
            state.mark_read_to_end(PAIR, scan_started_at=self.LAST_READ.received_at + read_to_end_after)

        start = state.get_scan_start(PAIR, not_before=not_before)

        assert start == expected
        assert isinstance(start, EventPosition) is isinstance(expected, EventPosition)

    @pytest.mark.parametrize(
        ("position", "expected"),
        [
            pytest.param(EventPosition(LAST_READ.received_at, 8), EventPosition(LAST_READ.received_at, 8)),
            pytest.param(EventPosition(LAST_READ.received_at, 6), LAST_READ, id="lower-id-at-the-same-time"),
            pytest.param(
                EventPosition(LAST_READ.received_at - timedelta(seconds=1), 9), LAST_READ, id="earlier"
            ),
        ],
    )
    def test_advance_never_moves_back(self, position, expected):
        state = EventReadingState()
        state.advance(PAIR, self.LAST_READ)

        state.advance(PAIR, position)

        assert state.get_position(PAIR) == expected

    def test_a_settled_pair_that_is_read_further_starts_an_overlap_earlier_until_it_is_settled_again(self):
        newer = EventPosition(self.LONG_AFTER_LAST_READ, 8)
        state = EventReadingState()
        state.advance(PAIR, self.LAST_READ)
        state.mark_read_to_end(PAIR, scan_started_at=self.LONG_AFTER_LAST_READ)

        state.advance(PAIR, newer)
        # The scan that read the newer event started too soon after it to settle it.
        state.mark_read_to_end(PAIR, scan_started_at=newer.received_at + timedelta(seconds=1))

        assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == newer.received_at - WATERMARK_OVERLAP

        state.mark_read_to_end(PAIR, scan_started_at=newer.received_at + timedelta(hours=1))

        assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == newer

    @pytest.mark.parametrize(
        ("settled", "unapplied", "expected", "expected_start"),
        [
            pytest.param(
                LAST_READ,
                EventPosition(LAST_READ.received_at - timedelta(minutes=5), 3),
                EventPosition(LAST_READ.received_at - timedelta(minutes=5), 2),
                EventPosition(LAST_READ.received_at - timedelta(minutes=5), 2),
                id="earlier-event",
            ),
            pytest.param(
                LAST_READ,
                LAST_READ,
                EventPosition(LAST_READ.received_at, LAST_READ.id - 1),
                EventPosition(LAST_READ.received_at, LAST_READ.id - 1),
                id="the-last-event-read",
            ),
            pytest.param(
                LAST_READ,
                EventPosition(LAST_READ.received_at + timedelta(minutes=5), 9),
                LAST_READ,
                LAST_READ,
                id="later-event",
            ),
            # Only the events before the unapplied one are settled: the overlap is read again.
            pytest.param(
                EventPosition(LAST_READ.received_at - timedelta(minutes=5), 3),
                EventPosition(LAST_READ.received_at - timedelta(minutes=2), 5),
                EventPosition(LAST_READ.received_at - timedelta(minutes=2), 4),
                LAST_READ.received_at - timedelta(minutes=2) - WATERMARK_OVERLAP,
                id="event-after-the-settled-position",
            ),
            pytest.param(
                EventPosition(LAST_READ.received_at - timedelta(minutes=5), 3),
                EventPosition(LAST_READ.received_at - timedelta(minutes=8), 2),
                EventPosition(LAST_READ.received_at - timedelta(minutes=8), 1),
                EventPosition(LAST_READ.received_at - timedelta(minutes=8), 1),
                id="event-before-the-settled-position",
            ),
            pytest.param(
                None,
                EventPosition(LAST_READ.received_at - timedelta(minutes=5), 3),
                EventPosition(LAST_READ.received_at - timedelta(minutes=5), 2),
                LAST_READ.received_at - timedelta(minutes=5) - WATERMARK_OVERLAP,
                id="nothing-settled",
            ),
        ],
    )
    def test_move_back_before_makes_the_next_scan_read_the_event_again(
        self, settled, unapplied, expected, expected_start
    ):
        state = EventReadingState()
        if settled is not None:
            state.advance(PAIR, settled)
            state.mark_read_to_end(PAIR, scan_started_at=self.LONG_AFTER_LAST_READ)
        state.advance(PAIR, self.LAST_READ)

        state.move_back_before(PAIR, unapplied)

        assert state.get_position(PAIR) == expected
        start = state.get_scan_start(PAIR, not_before=RUN_AFTER)
        assert start == expected_start
        assert isinstance(start, EventPosition) is isinstance(expected_start, EventPosition)

    def test_move_back_before_leaves_a_pair_that_was_not_read_alone(self):
        state = EventReadingState()

        state.move_back_before(PAIR, self.LAST_READ)

        assert state.get_position(PAIR) is None

    def test_rotate_starts_after_the_pair_the_previous_call_started_with(self):
        first, second, third = ("github", "push"), ("github", "release"), ("gitlab", "push")
        state = EventReadingState()

        orders = [
            state.rotate({third, first, second}),
            state.rotate({third, first, second}),
            # The pair the previous call started with is no longer waited for.
            state.rotate({third, first}),
            state.rotate({third, first}),
            state.rotate(set()),
            state.rotate({second}),
        ]

        assert orders == [
            [first, second, third],
            [second, third, first],
            [third, first],
            [first, third],
            [],
            [second],
        ]

    @pytest.mark.parametrize(
        ("rotation_start", "expected_first"),
        [
            pytest.param(("github", "push"), ("github", "push"), id="pair-of-the-next-call"),
            pytest.param(("github", "pushed"), ("github", "release"), id="pair-that-is-no-longer-there"),
            pytest.param(("gitlab", "release"), ("github", "push"), id="after-the-last-pair"),
        ],
    )
    def test_rotate_starts_with_the_pair_set_as_rotation_start(self, rotation_start, expected_first):
        pairs = [("github", "push"), ("github", "release"), ("gitlab", "push")]
        state = EventReadingState()
        # Left alone, the third call starts with the last pair.
        for _ in range(2):
            state.rotate(pairs)

        state.set_rotation_start(rotation_start)

        order = state.rotate(pairs)
        start = pairs.index(expected_first)
        assert order == pairs[start:] + pairs[:start]
        # From there on one pair further with every call again.
        assert state.rotate(pairs) == order[1:] + order[:1]

    @pytest.mark.parametrize(
        ("change", "expected"),
        [
            pytest.param(lambda state, pair, position: None, False, id="never-scanned"),
            pytest.param(
                lambda state, pair, position: state.mark_read_to_end(pair, scan_started_at=NOW),
                True,
                id="scan-reached-the-end",
            ),
            pytest.param(
                lambda state, pair, position: (
                    state.mark_read_to_end(pair, scan_started_at=NOW),
                    state.mark_behind(pair),
                ),
                False,
                id="later-scan-was-cut-short",
            ),
            pytest.param(
                lambda state, pair, position: (
                    state.mark_read_to_end(pair, scan_started_at=NOW),
                    # Not before the last event read, so the position stays.
                    state.move_back_before(pair, EventPosition(NOW, 9)),
                ),
                False,
                id="moved-back",
            ),
            pytest.param(
                lambda state, pair, position: (
                    state.mark_read_to_end(pair, scan_started_at=NOW),
                    state.retain({(SOURCE, "push")}),
                    state.advance(pair, position),
                ),
                False,
                id="forgotten",
            ),
        ],
    )
    def test_is_read_to_end(self, change, expected):
        state = EventReadingState()
        state.advance(PAIR, self.LAST_READ)

        change(state, PAIR, self.LAST_READ)

        assert state.is_read_to_end(PAIR) is expected
        assert state.get_position(PAIR) == self.LAST_READ

    def test_retain_forgets_that_a_pair_was_settled(self):
        state = EventReadingState()
        state.advance(PAIR, self.LAST_READ)
        state.mark_read_to_end(PAIR, scan_started_at=self.LONG_AFTER_LAST_READ)

        state.retain(set())
        state.advance(PAIR, self.LAST_READ)

        assert (
            state.get_scan_start(PAIR, not_before=RUN_AFTER) == self.LAST_READ.received_at - WATERMARK_OVERLAP
        )

    def test_copy_does_not_change_with_the_state_it_was_copied_from(self):
        state = EventReadingState()
        state.advance(PAIR, self.LAST_READ)
        state.mark_read_to_end(PAIR, scan_started_at=self.LONG_AFTER_LAST_READ)
        state.rotate([PAIR, (SOURCE, "push")])
        state.mark_deferral_logged()
        copy = state.copy()

        state.advance(PAIR, EventPosition(NOW, 9))
        state.retain(set())
        state.rotate([PAIR, (SOURCE, "push")])
        state.mark_backlog_logged()

        assert copy.get_position(PAIR) == self.LAST_READ
        assert copy.get_scan_start(PAIR, not_before=RUN_AFTER) == self.LAST_READ
        assert copy.is_read_to_end(PAIR)
        assert copy.rotate([PAIR, (SOURCE, "push")]) == [(SOURCE, "push"), PAIR]
        assert copy.is_backlog_log_due()
        assert not copy.is_deferral_log_due()


class TestFindWaitMatches:
    def test_one_event_satisfies_every_wait_it_matches_and_each_wait_gets_its_earliest_event(
        self, park_task, session
    ):
        waiting_for_42 = [park_task(match={"pr_number": "42"}) for _ in range(3)]
        waiting_for_7 = park_task(match={"pr_number": "7"})
        park_task(match={"pr_number": "1"})
        first_42 = _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "42"})
        _add_event(session, PARKED_AT + timedelta(minutes=2), keys={"pr_number": "42"})
        first_7 = _add_event(session, PARKED_AT + timedelta(minutes=3), keys={"pr_number": "7"})
        state = EventReadingState()

        matches = find_wait_matches(session=session, state=state)

        assert sorted(matches) == sorted(
            [
                *(_match(ti, first_42) for ti in waiting_for_42),
                _match(waiting_for_7, first_7),
            ]
        )
        assert state.get_position(PAIR) == _position(first_7)

    @pytest.mark.parametrize(
        ("match", "keys"),
        [
            pytest.param({}, {"pr_number": "42"}, id="empty-match"),
            pytest.param({}, {}, id="empty-match-no-keys"),
            pytest.param({"pr_number": "42"}, {"pr_number": "42", "repo": "apache/airflow"}, id="subset"),
            pytest.param({"pr_number": "42", "repo": "a"}, {"pr_number": "42", "repo": "a"}, id="all-names"),
            pytest.param({"pr_number": "42"}, {"pr_number": "7"}, id="other-value"),
            pytest.param({"pr_number": "42"}, {"repo": "apache/airflow"}, id="name-missing"),
            pytest.param(
                {"pr_number": "42", "repo": "a"}, {"pr_number": "42", "repo": "b"}, id="one-differs"
            ),
            pytest.param({"pr_number": "42", "repo": "a"}, {"pr_number": "42"}, id="one-missing"),
            pytest.param({"pr_number": FROM_RUN}, {"pr_number": "42"}, id="unresolved-from-run"),
            pytest.param({"pr_number": 42}, {"pr_number": "42"}, id="number-is-not-a-string"),
        ],
    )
    def test_a_wait_is_matched_exactly_when_match_keys_says_so(self, park_task, session, match, keys):
        ti = park_task(match=match)
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), keys=keys)

        matches = find_wait_matches(session=session, state=EventReadingState())

        expected = [_match(ti, event)] if match_keys(match, keys) else []
        assert matches == expected

    def test_an_event_satisfies_only_the_waits_whose_bound_it_was_received_after(self, park_task, session):
        first_event_at = PARKED_AT + timedelta(minutes=1)
        second_event_at = PARKED_AT + timedelta(minutes=2)
        waits_from_run_after = park_task(match={"pr_number": "42"}, match_after=RUN_AFTER)
        # A task that already consumed the first event and parked again.
        waits_after_first = park_task(match={"pr_number": "42"}, match_after=first_event_at)
        waits_after_second = park_task(match={"pr_number": "42"}, match_after=second_event_at)
        first = _add_event(session, first_event_at, keys={"pr_number": "42"})
        second = _add_event(session, second_event_at, keys={"pr_number": "42"})

        matches = find_wait_matches(session=session, state=EventReadingState())

        assert waits_after_second.id not in {match.ti_id for match in matches}
        assert sorted(matches) == sorted(
            [
                _match(waits_from_run_after, first),
                _match(waits_after_first, second),
            ]
        )

    @pytest.mark.parametrize(
        "make_unresolvable",
        [
            pytest.param(
                lambda ti, wait: setattr(ti, "state", TaskInstanceState.SUCCESS), id="marked-success"
            ),
            pytest.param(lambda ti, wait: setattr(ti, "state", TaskInstanceState.SCHEDULED), id="resumed"),
            pytest.param(lambda ti, wait: setattr(wait, "resolved_at", PARKED_AT), id="wait-resolved"),
            # An archived attempt is failed when it is archived; the state is kept here to show that
            # the live-attempt filter alone already excludes it.
            pytest.param(lambda ti, wait: setattr(ti, "working_set", None), id="archived-attempt"),
        ],
    )
    def test_only_unresolved_waits_of_live_waiting_task_instances_are_looked_at(
        self, park_task, session, make_unresolvable
    ):
        ti = park_task()
        make_unresolvable(ti, _get_wait(session, ti))
        session.flush()
        _add_event(session, PARKED_AT + timedelta(minutes=1))
        state = EventReadingState()

        with count_queries() as queries:
            matches = find_wait_matches(session=session, state=state)

        assert matches == []
        assert state.get_position(PAIR) is None
        # Nothing waits, so the events are not read at all.
        assert sum(queries.values()) == 1

    def test_dag_run_id_restricts_the_waits_to_one_run(self, park_task, session):
        # The other run parked earlier: its park time must not widen the scan for the selected run.
        other = park_task(created_at=PARKED_AT - timedelta(hours=1))
        selected = park_task(created_at=PARKED_AT)
        before_selected_parked = _add_event(session, PARKED_AT - timedelta(minutes=30))
        after_selected_parked = _add_event(session, PARKED_AT + timedelta(minutes=1))

        matches = find_wait_matches(
            session=session, state=EventReadingState(), dag_run_id=selected.dag_run.id
        )

        assert matches == [_match(selected, after_selected_parked)]
        assert sorted(find_wait_matches(session=session, state=EventReadingState())) == sorted(
            _match(ti, before_selected_parked) for ti in (other, selected)
        )

    def test_a_run_without_new_events_costs_one_query_and_one_per_waited_pair(self, park_task, session):
        park_task()
        park_task(match={"pr_number": "42"})
        park_task(type="pull_request.closed")
        # Too old to be read again, and of a pair nothing waits for.
        _add_event(session, PARKED_AT - WATERMARK_OVERLAP)
        _add_event(session, PARKED_AT + timedelta(minutes=1), type="push")
        state = EventReadingState()

        with count_queries() as queries, _record_statements(session) as statements:
            matches = find_wait_matches(session=session, state=state)

        assert matches == []
        assert (state.get_position(PAIR), state.get_position((SOURCE, "pull_request.closed"))) == (None, None)
        assert sum(queries.values()) == 3
        assert _find_statements_reading_payloads(statements) == []

    def test_reads_event_ids_keys_and_times_only(self, park_task, session):
        ti = park_task()
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), payload={"large": "x" * 1000})
        session.expire_all()

        with _record_statements(session) as statements:
            matches = find_wait_matches(session=session, state=EventReadingState())

        assert matches == [_match(ti, event)]
        assert _find_statements_reading_payloads(statements) == []
        event_selects = [statement for statement in statements if "FROM event " in statement]
        assert len(event_selects) == 1
        # Some backends quote the column name "keys".
        assert re.sub(r'[`"]', "", event_selects[0]).startswith(
            "SELECT event.id, event.keys, event.received_at FROM event "
        )

    def test_first_scan_of_a_pair_starts_an_overlap_before_its_oldest_wait_parked(self, park_task, session):
        # match_after is far back, as for a run that waited long before this task parked.
        oldest = park_task(created_at=PARKED_AT, match_after=RUN_AFTER)
        newer = park_task(created_at=PARKED_AT + timedelta(minutes=10), match_after=RUN_AFTER)
        # Stored before the oldest wait parked, so its lookup at park time has seen this one.
        _add_event(session, PARKED_AT - WATERMARK_OVERLAP)
        # Received just before the oldest wait parked: it may have been committed after the lookup.
        committed_late = _add_event(session, PARKED_AT - WATERMARK_OVERLAP + timedelta(seconds=1))
        state = EventReadingState()

        matches = find_wait_matches(session=session, state=state)

        assert sorted(matches) == sorted(_match(ti, committed_late) for ti in (oldest, newer))
        assert state.get_position(PAIR) == _position(committed_late)

    @time_machine.travel(PARKED_AT + timedelta(minutes=10) + 2 * WATERMARK_OVERLAP, tick=False)
    def test_next_scan_starts_an_overlap_before_the_last_event_read(self, park_task, session):
        ti = park_task(match={"pr_number": "42"})
        last_read = _add_event(session, PARKED_AT + timedelta(minutes=10), keys={"pr_number": "7"})
        state = EventReadingState()
        assert find_wait_matches(session=session, state=state) == []
        assert state.get_position(PAIR) == _position(last_read)
        # Both were received before the last event read and committed after it was read.
        _add_event(session, last_read.received_at - WATERMARK_OVERLAP, keys={"pr_number": "42"})
        inside_overlap = _add_event(
            session,
            last_read.received_at - WATERMARK_OVERLAP + timedelta(seconds=1),
            keys={"pr_number": "42"},
        )

        matches = find_wait_matches(session=session, state=state)

        assert matches == [_match(ti, inside_overlap)]
        # Reading the overlap again does not move the position back.
        assert state.get_position(PAIR) == _position(last_read)

    @time_machine.travel(
        PARKED_AT + timedelta(minutes=10) + 2 * WATERMARK_OVERLAP + timedelta(seconds=1), tick=False
    )
    def test_scan_of_a_pair_read_to_the_end_two_overlaps_after_its_last_event_starts_after_that_event(
        self, park_task, session
    ):
        ti = park_task(match={"pr_number": "42"})
        last_read = _add_event(session, PARKED_AT + timedelta(minutes=10), keys={"pr_number": "7"})
        state = EventReadingState()
        find_wait_matches(session=session, state=state)
        # Under the documented bounds no event can turn up this long after the time it was received.
        _add_event(session, last_read.received_at - timedelta(seconds=1), keys={"pr_number": "42"})

        with count_queries() as queries:
            matches = find_wait_matches(session=session, state=state)

        assert matches == []
        # The waited pairs and one page without a row: the waits of the pair are not loaded.
        assert sum(queries.values()) == 2

        # Received at the same time as the last event read, so only its id puts it after that one.
        same_time = _add_event(session, last_read.received_at, keys={"pr_number": "42"})

        assert find_wait_matches(session=session, state=state) == [_match(ti, same_time)]
        assert state.get_position(PAIR) == _position(same_time)

    def test_first_scan_after_a_gap_reads_the_overlap_for_a_wait_that_turned_up_in_between(
        self, park_task, session
    ):
        received_at = PARKED_AT + timedelta(minutes=10)
        # Keeps the pair read while nothing else waits for it.
        park_task(match={"pr_number": "7"})
        event = _add_event(session, received_at, keys={"pr_number": "42"})
        state = EventReadingState()
        with time_machine.travel(received_at + timedelta(milliseconds=2), tick=False):
            assert find_wait_matches(session=session, state=state) == []
        # Parked before the event was committed, and committed itself after the event was read.
        late = park_task(match={"pr_number": "42"}, created_at=received_at - timedelta(milliseconds=1))

        # The event is old by now, but no scan has read the overlap before it since.
        with time_machine.travel(received_at + timedelta(minutes=5), tick=False):
            matches = find_wait_matches(session=session, state=state)
            with count_queries() as queries:
                matches_of_next_call = find_wait_matches(session=session, state=state)

        assert matches == [_match(late, event)]
        assert matches_of_next_call == []
        # That scan settled the event: the waited pairs and one page without a row.
        assert sum(queries.values()) == 2

    def test_pair_that_gets_events_again_is_read_with_the_overlap_again(self, park_task, session):
        ti = park_task(match={"pr_number": "42"})
        settled = _add_event(session, PARKED_AT + timedelta(minutes=10), keys={"pr_number": "7"})
        state = EventReadingState()
        with time_machine.travel(NOW, tick=False):
            find_wait_matches(session=session, state=state)
            assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == _position(settled)
            newer = _add_event(session, NOW, keys={"pr_number": "7"})
            find_wait_matches(session=session, state=state)
            # Received before the newer event and committed after it was read.
            committed_late = _add_event(session, NOW - timedelta(seconds=1), keys={"pr_number": "42"})

            matches = find_wait_matches(session=session, state=state)

        assert matches == [_match(ti, committed_late)]
        assert state.get_position(PAIR) == _position(newer)

    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    @time_machine.travel(NOW, tick=False)
    def test_scan_whose_last_page_is_full_reaches_the_end(self, park_task, session):
        park_task(match={"pr_number": "42"})
        events = [
            _add_event(session, PARKED_AT + timedelta(minutes=index), keys={"pr_number": "7"})
            for index in (1, 2)
        ]
        state = EventReadingState()

        find_wait_matches(session=session, state=state)

        assert state.is_read_to_end(PAIR)
        assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == _position(events[1])

    def test_scan_that_finds_no_event_reaches_the_end(self, park_task, session):
        park_task(match={"pr_number": "42"})
        park_task(type="push")
        received_at = PARKED_AT + timedelta(minutes=10)
        event = _add_event(session, received_at, keys={"pr_number": "7"})
        state = EventReadingState()
        with time_machine.travel(received_at + timedelta(seconds=1), tick=False):
            find_wait_matches(session=session, state=state)
        assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == received_at - WATERMARK_OVERLAP
        position = _position(event)
        # Gone, e.g. deleted by the retention sweep.
        session.execute(delete(Event).where(Event.id == event.id))

        with time_machine.travel(NOW, tick=False):
            find_wait_matches(session=session, state=state)

        assert state.is_read_to_end(PAIR)
        assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == position
        # A pair without any event was read to its end as well.
        assert state.is_read_to_end((SOURCE, "push"))
        assert state.get_position((SOURCE, "push")) is None

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    @time_machine.travel(NOW, tick=False)
    def test_scan_that_the_time_budget_stops_does_not_reach_the_end_and_settles_what_it_read(
        self, park_task, session
    ):
        park_task(match={"pr_number": "42"})
        events = [
            _add_event(session, PARKED_AT + timedelta(minutes=10 * index), keys={"pr_number": "7"})
            for index in (1, 2, 3)
        ]
        state = EventReadingState()
        state.mark_read_to_end(PAIR, scan_started_at=NOW)

        # time_machine does not move time.monotonic, so the time is up after one page.
        find_wait_matches(session=session, state=state)

        assert state.get_position(PAIR) == _position(events[1])
        assert not state.is_read_to_end(PAIR)
        # Old enough when the scan started: the next one does not read the overlap before it.
        assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == _position(events[1])

        find_wait_matches(session=session, state=state)

        assert state.get_position(PAIR) == _position(events[2])
        assert state.is_read_to_end(PAIR)
        assert state.get_scan_start(PAIR, not_before=RUN_AFTER) == _position(events[2])

    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    def test_scan_stopped_before_it_got_back_to_the_last_event_read_settles_nothing(
        self, park_task, session, sweep_clock
    ):
        # Read in this order by the first call, so the second starts with the pair without events.
        behind, without_events = (SOURCE, "build.finished"), (SOURCE, "build.started")
        for _, type in (behind, without_events):
            park_task(type=type, match={"pr_number": "42"})
        events = [
            _add_event(
                session, PARKED_AT + timedelta(seconds=10 * index), type=behind[1], keys={"pr_number": "7"}
            )
            for index in range(1, 5)
        ]
        state = EventReadingState()
        with time_machine.travel(events[3].received_at + timedelta(seconds=1), tick=False):
            find_wait_matches(session=session, state=state)
        assert state.get_position(behind) == _position(events[3])
        # The time is up when it is looked at for the second time: the pair that has events is
        # stopped after the first of the two pages of its overlap.
        sweep_clock.step = 0.6

        with time_machine.travel(NOW, tick=False):
            find_wait_matches(session=session, state=state)

        assert not state.is_read_to_end(behind)
        # A wait that turned up since the first call can need an event of the page not read again.
        assert state.get_scan_start(behind, not_before=RUN_AFTER) == events[3].received_at - WATERMARK_OVERLAP

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @time_machine.travel(NOW, tick=False)
    def test_pair_that_a_call_did_not_get_to_stays_as_the_call_before_left_it(self, park_task, session):
        for type in ("build.finished", "build.started"):
            park_task(type=type)
            _add_event(session, PARKED_AT + timedelta(minutes=1), type=type)
        state = EventReadingState()
        state.mark_read_to_end((SOURCE, "build.started"), scan_started_at=NOW)

        # time_machine does not move time.monotonic, so the time is up after the first pair.
        find_wait_matches(session=session, state=state)

        assert state.get_position((SOURCE, "build.started")) is None
        assert state.is_read_to_end((SOURCE, "build.started"))

    @time_machine.travel(PARKED_AT + timedelta(minutes=11), tick=False)
    def test_position_stays_when_nothing_newer_was_read(self, park_task, session):
        park_task(match={"pr_number": "42"})
        earlier = _add_event(session, PARKED_AT + timedelta(minutes=10), keys={"pr_number": "7"})
        last_read = _add_event(
            session, PARKED_AT + timedelta(minutes=10, seconds=30), keys={"pr_number": "7"}
        )
        state = EventReadingState()
        find_wait_matches(session=session, state=state)
        position = _position(last_read)
        # Only an event inside the overlap is left, e.g. after the retention sweep.
        session.execute(delete(Event).where(Event.id == last_read.id))

        find_wait_matches(session=session, state=state)

        assert _position(earlier) < position
        assert state.get_position(PAIR) == position

    def test_position_from_before_the_oldest_wait_parked_is_not_used(self, park_task, session):
        ti = park_task(created_at=PARKED_AT)
        # Received while nothing waited for the pair, between a stale position and the park time.
        _add_event(session, PARKED_AT - timedelta(minutes=30))
        after_park = _add_event(session, PARKED_AT + timedelta(minutes=1))
        state = EventReadingState()
        state.advance(PAIR, EventPosition(PARKED_AT - timedelta(hours=1), 1))

        matches = find_wait_matches(session=session, state=state)

        assert matches == [_match(ti, after_park)]
        assert state.get_position(PAIR) == _position(after_park)

    def test_positions_of_pairs_nothing_waits_for_are_dropped(self, park_task, session):
        park_task()
        position = EventPosition(PARKED_AT + timedelta(minutes=5), 1)
        other_pairs = [(SOURCE, "push"), ("gitlab", TYPE)]
        state = EventReadingState()
        for pair in (PAIR, *other_pairs):
            state.advance(pair, position)

        find_wait_matches(session=session, state=state)

        assert state.get_position(PAIR) == position
        assert [state.get_position(pair) for pair in other_pairs] == [None, None]

    @mock.patch("airflow.events.waits.EVENT_PAGES_PER_TICK", 2)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    def test_a_pair_that_is_behind_catches_up_in_one_call_while_the_time_lasts(
        self, park_task, session, sweep_clock
    ):
        ti = park_task(match={"pr_number": "42"})
        for index in range(1, 7):
            _add_event(session, PARKED_AT + timedelta(minutes=10 * index), keys={"pr_number": "7"})
        matching = _add_event(session, PARKED_AT + timedelta(minutes=70), keys={"pr_number": "42"})
        state = EventReadingState()

        with count_queries() as queries:
            matches = find_wait_matches(session=session, state=state)

        assert matches == [_match(ti, matching)]
        assert state.get_position(PAIR) == _position(matching)
        # The waited pairs, the waits of the pair once, and four pages of events.
        assert sum(queries.values()) == 6

    @mock.patch("airflow.events.waits.EVENT_PAGES_PER_TICK", 1)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    def test_pairs_that_are_behind_continue_in_turn_after_every_pair_was_read(
        self, park_task, session, sweep_clock
    ):
        types = ["build.finished", "build.started"]
        events = {}
        for type in types:
            park_task(type=type, match={"pr_number": "42"})
            events[type] = [
                _add_event(session, PARKED_AT + timedelta(minutes=index), type=type) for index in range(1, 7)
            ]
        state = EventReadingState()
        # The time is up when it is looked at for the fourth time, so the call reads four pages.
        sweep_clock.step = 0.25

        find_wait_matches(session=session, state=state)

        # Two pages of each: the pair read first got no third page before the other got its second.
        assert [state.get_position((SOURCE, type)) for type in types] == [
            _position(events["build.finished"][3]),
            _position(events["build.started"][3]),
        ]

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    @time_machine.travel(NOW, tick=False)
    def test_time_is_checked_between_the_pages_of_a_pair(self, park_task, session):
        park_task(match={"pr_number": "42"})
        events = [
            _add_event(session, PARKED_AT + timedelta(minutes=index), keys={"pr_number": "7"})
            for index in range(1, 6)
        ]
        state = EventReadingState()

        read_up_to = []
        for _ in range(3):
            # time_machine does not move time.monotonic, so the time is up after one page.
            find_wait_matches(session=session, state=state)
            read_up_to.append(state.get_position(PAIR))

        # The events are old, so a scan that was stopped goes on after the last event it read.
        assert read_up_to == [_position(events[1]), _position(events[3]), _position(events[4])]

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @mock.patch("airflow.events.waits.EVENT_PAGES_PER_TICK", 1)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    @time_machine.travel(PARKED_AT + timedelta(seconds=10), tick=False)
    def test_pages_inside_the_overlap_do_not_count_so_a_busy_pair_still_advances(self, park_task, session):
        park_task(match={"pr_number": "42"})
        # More events inside one overlap than a call may read new pages of.
        events = [
            _add_event(session, PARKED_AT + timedelta(seconds=index), keys={"pr_number": "7"})
            for index in range(1, 7)
        ]
        state = EventReadingState()

        read_up_to = []
        for _ in range(3):
            # The time is up from the start, but not looked at before a page of new events was read.
            find_wait_matches(session=session, state=state)
            read_up_to.append(state.get_position(PAIR))

        assert read_up_to == [_position(events[1]), _position(events[3]), _position(events[5])]

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    def test_every_call_starts_one_pair_further_so_no_pair_is_left_out_for_good(self, park_task, session):
        types = ["pull_request.closed", "pull_request.merged", "pull_request.opened"]
        # Parked and stored in another order than the pairs are read in.
        for type in reversed(types):
            park_task(type=type)
            _add_event(session, PARKED_AT + timedelta(minutes=1), type=type)
        state = EventReadingState()

        # time_machine does not move time.monotonic, so the time is up after the first pair.
        matched_types = [
            [match.type for match in find_wait_matches(session=session, state=state)] for _ in range(4)
        ]

        # Nothing was resumed, so the fourth call starts over and finds no event it has not read.
        assert matched_types == [[types[0]], [types[1]], [types[2]], []]

    @time_machine.travel(NOW, tick=False)
    def test_call_that_ran_out_of_time_is_continued_with_the_first_pair_it_left_out(
        self, park_task, session, sweep_clock
    ):
        types = ["build.finished", "build.started", "pull_request.closed", "pull_request.merged", "push"]
        for type in types:
            park_task(type=type)
            _add_event(session, PARKED_AT + timedelta(minutes=1), type=type)
        state = EventReadingState()
        # The time is up when it is looked at for the second time, so a call reads two pairs.
        sweep_clock.step = 0.5

        matched_types = [
            [match.type for match in find_wait_matches(session=session, state=state)] for _ in range(4)
        ]

        # Starting one pair further each time would reach the last pair with the fourth call only.
        # Nothing was resumed: the third call goes on with pairs that have no event it has not read.
        assert matched_types == [types[:2], types[2:4], types[4:], []]

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 2)
    def test_call_stopped_in_the_pair_it_started_with_is_not_continued_with_that_pair(
        self, park_task, session
    ):
        behind, other = (SOURCE, "build.finished"), (SOURCE, "build.started")
        for _, type in (behind, other):
            park_task(type=type)
        for index in range(1, 6):
            _add_event(session, PARKED_AT + timedelta(minutes=index), type=behind[1])
        event_of_other = _add_event(session, PARKED_AT + timedelta(minutes=1), type=other[1])
        state = EventReadingState()

        # time_machine does not move time.monotonic, so the time is up after one page: the first
        # call does not get through the pair it starts with.
        for _ in range(2):
            find_wait_matches(session=session, state=state)

        assert state.get_position(other) == _position(event_of_other)

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", 3)
    @time_machine.travel(NOW, tick=False)
    def test_running_out_of_time_is_logged_at_most_once_a_minute(
        self, park_task, session, sweep_clock, caplog
    ):
        park_task(type="build.finished")
        park_task(type="build.started")
        for index in range(1, 5):
            _add_event(session, PARKED_AT + timedelta(minutes=index), type="build.finished")
        state = EventReadingState()

        logged_after_each_call = []
        for now in (0.0, 59.0, 60.0):
            sweep_clock.now = now
            find_wait_matches(session=session, state=state)
            logged_after_each_call.append(
                [
                    (entry["log_level"], entry["pairs_not_read"], entry["pairs_not_read_to_the_end"])
                    for entry in caplog.entries
                    if entry["event"].startswith("Reading events for waiting tasks used up its time budget")
                ]
            )

        # The first call stops after one page of the first pair. The third starts with the first
        # pair again, reads its last page and leaves the other pair.
        assert logged_after_each_call == [
            [("info", 1, 1)],
            [("info", 1, 1)],
            [("info", 1, 1), ("info", 1, 0)],
        ]

    def test_a_call_that_reads_everything_logs_nothing(self, park_task, session, caplog):
        park_task()
        _add_event(session, PARKED_AT + timedelta(minutes=1))

        find_wait_matches(session=session, state=EventReadingState())

        assert not [entry for entry in caplog.entries if "time budget" in entry["event"]]


class TestResumeMatchedWaits:
    @time_machine.travel(NOW, tick=False)
    def test_resumes_every_matched_task_with_its_event(self, park_task, session):
        tis = [park_task(match={"pr_number": "42"}) for _ in range(2)]
        other = park_task(match={"pr_number": "7"})
        event = _add_event(
            session,
            PARKED_AT + timedelta(minutes=1),
            keys={"pr_number": "42"},
            payload={"conclusion": "success"},
        )
        matches = [_match(ti, event) for ti in tis]
        session.expire_all()

        resumed = resume_matched_waits(matches, session=session)

        assert resumed == ResumedWaits({ti.id for ti in tis}, set())
        for ti in tis:
            assert _get_resume_event(session, ti) == build_resume_payload(event)
            assert (ti.state, ti.next_method, ti.scheduled_dttm, ti.trigger_id) == (
                TaskInstanceState.SCHEDULED,
                "execute_complete",
                NOW,
                None,
            )
            # The kwargs the task parked with are kept next to the event.
            assert ti.next_kwargs["attempt"] == 1
            wait = _get_wait(session, ti)
            assert (wait.event_id, wait.resolved_at) == (event.id, NOW)
        session.refresh(other)
        assert other.state == TaskInstanceState.AWAITING_EVENT
        assert _get_wait(session, other).resolved_at is None

    def test_a_wait_is_resolved_once(self, park_task, session):
        ti = park_task()
        first = _add_event(session, PARKED_AT + timedelta(minutes=1))
        second = _add_event(session, PARKED_AT + timedelta(minutes=2))
        assert resume_matched_waits([_match(ti, first)], session=session).resumed == {ti.id}

        resumed = resume_matched_waits([_match(ti, second)], session=session)

        assert resumed == ResumedWaits(set(), set())
        assert _get_wait(session, ti).event_id == first.id
        assert _get_resume_event(session, ti)["id"] == first.id

    @pytest.mark.parametrize(
        "change_since_match",
        [
            pytest.param(lambda ti, wait: setattr(ti, "state", TaskInstanceState.FAILED), id="marked-failed"),
            pytest.param(lambda ti, wait: setattr(ti, "working_set", None), id="archived-attempt"),
            pytest.param(lambda ti, wait: setattr(wait, "resolved_at", PARKED_AT), id="wait-resolved"),
            pytest.param(
                lambda ti, wait: setattr(wait, "match_after", PARKED_AT + timedelta(minutes=1)),
                id="parked-again-after-this-event",
            ),
            pytest.param(lambda ti, wait: setattr(wait, "type", "push"), id="parked-again-for-another-type"),
            pytest.param(
                lambda ti, wait: setattr(wait, "source", "gitlab"), id="parked-again-for-another-source"
            ),
            pytest.param(
                lambda ti, wait: setattr(wait, "match", {"pr_number": "7"}),
                id="parked-again-for-other-keys",
            ),
        ],
    )
    def test_a_match_that_no_longer_holds_under_the_lock_is_not_applied(
        self, park_task, session, change_since_match
    ):
        ti = park_task(match={"pr_number": "42"})
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "42"})
        change_since_match(ti, _get_wait(session, ti))
        session.flush()
        state_before, kwargs_before = ti.state, ti.next_kwargs

        resumed = resume_matched_waits([_match(ti, event)], session=session)

        assert resumed == ResumedWaits(set(), set())
        session.refresh(ti)
        assert (ti.state, ti.next_kwargs) == (state_before, kwargs_before)
        assert _get_wait(session, ti).event_id is None

    def test_wait_is_read_from_the_database_not_from_the_session(self, park_task, session):
        ti = park_task()
        first = _add_event(session, PARKED_AT + timedelta(minutes=1))
        second = _add_event(session, PARKED_AT + timedelta(minutes=2))
        held = _get_wait(session, ti)
        session.commit()
        # Resolved by another scheduler while this session still holds the unresolved wait.
        _resolve_wait_in_another_session(ti, first)

        resumed = resume_matched_waits([_match(ti, second)], session=session)

        assert resumed == ResumedWaits(set(), set())
        assert held.event_id == first.id

    def test_a_task_instance_without_a_wait_row_is_not_resumed(self, park_task, session):
        ti = park_task(with_wait=False)
        event = _add_event(session, PARKED_AT + timedelta(minutes=1))

        assert resume_matched_waits([_match(ti, event)], session=session) == ResumedWaits(set(), set())
        session.refresh(ti)
        assert ti.state == TaskInstanceState.AWAITING_EVENT

    def test_a_match_whose_event_was_deleted_is_not_applied(self, park_task, session):
        tis = [park_task() for _ in range(2)]
        deleted = _add_event(session, PARKED_AT + timedelta(minutes=1))
        kept = _add_event(session, PARKED_AT + timedelta(minutes=2))
        matches = [
            _match(tis[0], deleted),
            _match(tis[1], kept),
        ]
        session.execute(delete(Event).where(Event.id == deleted.id))
        session.expire_all()

        assert resume_matched_waits(matches, session=session).resumed == {tis[1].id}
        session.refresh(tis[0])
        assert tis[0].state == TaskInstanceState.AWAITING_EVENT

    @mock.patch("airflow.events.waits.with_row_locks", autospec=True)
    def test_task_instances_locked_elsewhere_are_skipped(self, mock_with_row_locks, park_task, session):
        tis = [park_task() for _ in range(2)]
        event = _add_event(session, PARKED_AT + timedelta(minutes=1))

        def _lock_only_first(query, **_):
            # Simulate SKIP LOCKED skipping the other row, e.g. held by another scheduler.
            return query.where(TaskInstance.id == tis[0].id)

        mock_with_row_locks.side_effect = _lock_only_first

        resumed = resume_matched_waits([_match(ti, event) for ti in tis], session=session)

        assert resumed.resumed == {tis[0].id}
        session.refresh(tis[1])
        assert tis[1].state == TaskInstanceState.AWAITING_EVENT
        mock_with_row_locks.assert_called_once_with(
            mock.ANY, of=TaskInstance, skip_locked=True, session=session
        )

    @pytest.mark.backend("postgres", "mysql")
    def test_does_not_wait_for_a_task_instance_locked_by_another_transaction(self, park_task, session):
        locked, free = park_task(), park_task()
        event = _add_event(session, PARKED_AT + timedelta(minutes=1))
        matches = [_match(ti, event) for ti in (locked, free)]
        # Other connections only see what is committed.
        session.commit()

        def _resume_in_another_transaction() -> set[UUID]:
            with create_session(scoped=False) as other_session:
                return resume_matched_waits(matches, session=other_session).resumed

        with ThreadPoolExecutor(max_workers=1) as pool, create_session(scoped=False) as locker:
            locker.execute(select(TaskInstance.id).where(TaskInstance.id == locked.id).with_for_update())
            future = pool.submit(_resume_in_another_transaction)
            try:
                resumed = future.result(timeout=10)
            finally:
                locker.rollback()

        assert resumed == {free.id}
        session.refresh(locked)
        session.refresh(free)
        assert (locked.state, free.state) == (TaskInstanceState.AWAITING_EVENT, TaskInstanceState.SCHEDULED)
        assert _get_wait(session, locked).resolved_at is None

        # The same match is applied once the row is free again.
        assert resume_matched_waits(matches, session=session).resumed == {locked.id}

    def test_reads_the_task_instances_and_their_events_in_one_query_each(self, park_task, session):
        tis = [park_task() for _ in range(3)]
        events = [_add_event(session, PARKED_AT + timedelta(minutes=index)) for index in (1, 2)]
        matches = [
            _match(tis[0], events[0]),
            _match(tis[1], events[0]),
            _match(tis[2], events[1]),
        ]
        session.expire_all()

        with _record_statements(session) as statements:
            resume_matched_waits(matches, session=session)

        selects = [statement for statement in statements if statement.startswith("SELECT")]
        assert len(selects) == 2
        assert "FROM task_instance" in selects[0]
        assert "event_wait" in selects[0]
        assert "FROM event " in selects[1]

    @mock.patch("airflow.events.waits.RESUME_EVENT_BATCH_SIZE", 2)
    def test_events_are_loaded_a_few_at_a_time_and_their_copies_are_not_kept(self, park_task, session):
        tis = [park_task() for _ in range(4)]
        events = [_add_event(session, PARKED_AT + timedelta(minutes=index)) for index in (1, 2, 3)]
        # Two task instances resume with the first event, the others with an event of their own.
        matches = [_match(ti, event) for ti, event in zip(tis, [events[0], *events])]
        session.expire_all()

        with _record_statements(session) as statements:
            resumed = resume_matched_waits(matches, session=session)

        assert resumed.resumed == {ti.id for ti in tis}
        event_selects = [statement for statement in statements if statement.startswith("SELECT event.")]
        assert len(event_selects) == 2
        # Each task instance was written before the events of the next batch were loaded.
        assert "UPDATE task_instance" in " ".join(statements[: statements.index(event_selects[1])])
        # A payload can be large, and so is the copy of it that a resumed task instance holds.
        assert all("next_kwargs" in sa_inspect(ti).unloaded for ti in tis)
        assert [_get_resume_event(session, ti)["id"] for ti in tis] == [
            events[0].id,
            *(event.id for event in events),
        ]

    @time_machine.travel(NOW, tick=False)
    def test_reports_a_task_that_cannot_be_resumed_on_its_own(self, park_task, session):
        unresumable, resumable = park_task(), park_task()
        # Stored kwargs that do not decode into a dict.
        unresumable.next_kwargs = {"__classname__": "not.allowed.Thing", "__version__": 1, "__data__": {}}
        session.flush()
        event = _add_event(session, PARKED_AT + timedelta(minutes=1))

        resumed = resume_matched_waits(
            [_match(ti, event) for ti in (unresumable, resumable)], session=session
        )

        assert resumed == ResumedWaits({resumable.id}, {unresumable.id})
        session.refresh(unresumable)
        assert (unresumable.state, unresumable.next_method) == (TaskInstanceState.SCHEDULED, "__fail__")
        # Its wait is resolved like any other: nothing looks for another event for it.
        assert _get_wait(session, unresumable).resolved_at == NOW

    def test_no_matches_cost_no_query(self, session):
        with count_queries() as queries:
            assert resume_matched_waits([], session=session) == ResumedWaits(set(), set())

        assert sum(queries.values()) == 0


class TestResumeDirectly:
    @time_machine.travel(NOW, tick=False)
    def test_resume_with_event_resolves_the_wait_and_schedules_the_task(self, park_task, session):
        ti = park_task()
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), payload={"conclusion": "success"})
        wait = _get_wait(session, ti)

        resume_with_event(wait, event, task_instance=ti, session=session)

        assert _get_resume_event(session, ti) == build_resume_payload(event)
        assert ti.state == TaskInstanceState.SCHEDULED
        wait = _get_wait(session, ti)
        assert (wait.event_id, wait.resolved_at) == (event.id, NOW)

    def test_resume_with_event_hands_over_member_names_close_to_those_of_the_serializer(
        self, park_task, session
    ):
        keys = {"__typename": "dict", "__classname": "builtins.set", "classname__": "x"}
        payload = {
            "__typename": "airflow.sdk.definitions.asset.Asset",
            "__classname": "airflow.sdk.definitions.asset.Asset",
            "_type": "dict",
            "type": {"name": "n", "uri": "s3://bucket/key"},
            "checks": [{"__typename": "set", "classname__": "builtins.set", "_type": []}],
        }
        validate_event_content(keys=keys, payload=payload, max_payload_size=1024)
        ti = park_task()
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), keys=keys, payload=payload)

        resume_with_event(_get_wait(session, ti), event, task_instance=ti, session=session)

        assert ti.next_method == "execute_complete"
        resume_event = _get_resume_event(session, ti)
        assert resume_event == build_resume_payload(event)
        assert (resume_event["keys"], resume_event["payload"]) == (keys, payload)

    def test_resume_with_timeout_schedules_the_task_with_the_timeout_error(self, park_task, session):
        ti = park_task()

        resume_with_timeout(task_instance=ti, session=session)

        assert _get_resume_event(session, ti) == build_timeout_payload()
        assert (ti.state, ti.next_method) == (TaskInstanceState.SCHEDULED, "execute_complete")
        wait = _get_wait(session, ti)
        assert (wait.event_id, wait.resolved_at) == (None, None)


class TestExpireEventWaits:
    @time_machine.travel(NOW, tick=False)
    def test_resumes_tasks_past_their_timeout_with_the_timeout_error(self, park_task, session):
        timed_out = park_task(match={"pr_number": "42"}, timeout_at=NOW - timedelta(seconds=1))
        not_yet = park_task(timeout_at=NOW + timedelta(seconds=1))
        without_timeout = park_task()
        not_waiting = park_task(timeout_at=NOW - timedelta(seconds=1))
        not_waiting.state = TaskInstanceState.SUCCESS
        archived = park_task(timeout_at=NOW - timedelta(seconds=1))
        archived.working_set = None
        # Does not satisfy the wait of the task that timed out.
        _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "7"})
        session.flush()

        counts = expire_event_waits(session=session)

        assert counts == (0, 1, 0)
        assert _get_resume_event(session, timed_out) == build_timeout_payload()
        assert (timed_out.state, timed_out.next_method) == (TaskInstanceState.SCHEDULED, "execute_complete")
        assert _get_wait(session, timed_out).resolved_at is None
        for ti in (not_yet, without_timeout, archived):
            session.refresh(ti)
            assert (ti.state, ti.next_kwargs) == (TaskInstanceState.AWAITING_EVENT, {"attempt": 1})
        session.refresh(not_waiting)
        assert (not_waiting.state, not_waiting.next_kwargs) == (TaskInstanceState.SUCCESS, {"attempt": 1})

    @time_machine.travel(NOW, tick=False)
    def test_resumes_with_an_event_that_was_stored_before_the_timeout_was_handled(self, park_task, session):
        ti = park_task(match={"pr_number": "42"}, timeout_at=NOW - timedelta(seconds=1))
        _add_event(session, PARKED_AT + timedelta(minutes=2), keys={"pr_number": "42"})
        earliest = _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "42"})

        counts = expire_event_waits(session=session)

        assert counts == (1, 0, 0)
        assert _get_resume_event(session, ti) == build_resume_payload(earliest)
        assert ti.state == TaskInstanceState.SCHEDULED
        wait = _get_wait(session, ti)
        assert (wait.event_id, wait.resolved_at) == (earliest.id, NOW)

    @pytest.mark.parametrize(
        ("match_after", "received_at", "expected_counts"),
        [
            # The lookup at park time has seen what was stored an overlap before the task parked.
            pytest.param(RUN_AFTER, PARKED_AT - WATERMARK_OVERLAP, (0, 1, 0), id="before-the-overlap"),
            pytest.param(
                RUN_AFTER,
                PARKED_AT - WATERMARK_OVERLAP + timedelta(seconds=1),
                (1, 0, 0),
                id="inside-the-overlap",
            ),
            pytest.param(
                PARKED_AT - timedelta(seconds=10),
                PARKED_AT - timedelta(seconds=10),
                (0, 1, 0),
                id="inside-the-overlap-at-the-bound-of-the-wait",
            ),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    def test_last_lookup_reads_the_events_since_an_overlap_before_the_task_parked(
        self, park_task, session, match_after, received_at, expected_counts
    ):
        park_task(match_after=match_after, created_at=PARKED_AT, timeout_at=NOW - timedelta(seconds=1))
        _add_event(session, received_at)

        assert expire_event_waits(session=session) == expected_counts

    @pytest.mark.parametrize(
        ("read_up_to", "received_at", "expected_counts"),
        [
            # The sweep has compared every event up to an overlap before the last one it read.
            pytest.param(
                PARKED_AT + timedelta(minutes=30),
                PARKED_AT + timedelta(minutes=30) - WATERMARK_OVERLAP,
                (0, 1, 0),
                id="before-the-overlap-of-the-sweep",
            ),
            pytest.param(
                PARKED_AT + timedelta(minutes=30),
                PARKED_AT + timedelta(minutes=30) - WATERMARK_OVERLAP + timedelta(seconds=1),
                (1, 0, 0),
                id="inside-the-overlap-of-the-sweep",
            ),
            pytest.param(
                None, PARKED_AT + timedelta(minutes=10), (1, 0, 0), id="sweep-found-no-event-of-the-pair"
            ),
            # The sweep read the pair for an older wait, and not since this task parked.
            pytest.param(
                PARKED_AT - timedelta(hours=1),
                PARKED_AT - WATERMARK_OVERLAP,
                (0, 1, 0),
                id="sweep-behind-and-before-the-overlap-of-the-park",
            ),
            pytest.param(
                PARKED_AT - timedelta(hours=1),
                PARKED_AT - WATERMARK_OVERLAP + timedelta(seconds=1),
                (1, 0, 0),
                id="sweep-behind-and-inside-the-overlap-of-the-park",
            ),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    def test_last_lookup_starts_where_the_sweep_given_as_state_has_read_to(
        self, park_task, session, read_up_to, received_at, expected_counts
    ):
        park_task(created_at=PARKED_AT, timeout_at=NOW - timedelta(seconds=1))
        _add_event(session, received_at)
        state = EventReadingState()
        state.advance((SOURCE, "push"), EventPosition(NOW, 1))
        if read_up_to is not None:
            state.advance(PAIR, EventPosition(read_up_to, 1))
        state.mark_read_to_end(PAIR, scan_started_at=NOW)

        assert expire_event_waits(session=session, state=state) == expected_counts

    @pytest.mark.parametrize(
        "leave_behind",
        [
            pytest.param(lambda state: None, id="pair-never-read"),
            pytest.param(
                lambda state: (state.mark_read_to_end(PAIR, scan_started_at=NOW), state.mark_behind(PAIR)),
                id="scan-cut-short",
            ),
            pytest.param(
                lambda state: (
                    state.advance(PAIR, EventPosition(PARKED_AT + timedelta(minutes=30), 2)),
                    state.mark_read_to_end(PAIR, scan_started_at=NOW),
                    state.move_back_before(PAIR, EventPosition(PARKED_AT + timedelta(minutes=30), 2)),
                ),
                id="moved-back",
            ),
        ],
    )
    @mock.patch("airflow.events.waits.with_row_locks", autospec=True, side_effect=with_row_locks)
    @time_machine.travel(NOW, tick=False)
    def test_timeout_is_left_for_later_until_the_sweep_given_as_state_has_read_the_pair_to_the_end(
        self, mock_with_row_locks, park_task, session, leave_behind
    ):
        ti = park_task(timeout_at=NOW - timedelta(seconds=1))
        state = EventReadingState()
        # Another pair that was read to its end does not count.
        state.mark_read_to_end((SOURCE, "push"), scan_started_at=NOW)
        leave_behind(state)

        assert expire_event_waits(session=session, state=state) == (0, 0, 0)
        assert mock_with_row_locks.call_count == 0
        session.refresh(ti)
        assert (ti.state, ti.next_kwargs) == (TaskInstanceState.AWAITING_EVENT, {"attempt": 1})

        state.mark_read_to_end(PAIR, scan_started_at=NOW)

        assert expire_event_waits(session=session, state=state) == (0, 1, 0)
        assert _get_resume_event(session, ti) == build_timeout_payload()

    @mock.patch("airflow.events.waits.with_row_locks", autospec=True, side_effect=with_row_locks)
    @time_machine.travel(NOW, tick=False)
    def test_handles_the_most_overdue_first_and_those_equally_overdue_by_id(
        self, mock_with_row_locks, park_task, session
    ):
        tis = sorted((park_task() for _ in range(4)), key=_get_id_text)
        # The lowest id is the least overdue, so this is not the order of the ids.
        for ti, overdue in zip(tis, (1, 3, 3, 2)):
            ti.trigger_timeout = NOW - timedelta(seconds=overdue)
        session.flush()

        assert expire_event_waits(session=session, limit=3) == (0, 3, 0)

        locked_ids = [
            call.args[0].whereclause.compile().params["id_1"] for call in mock_with_row_locks.call_args_list
        ]
        assert locked_ids == [ti.id for ti in tis[1:]]
        session.refresh(tis[0])
        assert tis[0].state == TaskInstanceState.AWAITING_EVENT

    @time_machine.travel(NOW, tick=False)
    def test_candidates_are_read_in_the_order_of_their_timeout_and_then_of_their_id(self, park_task, session):
        park_task(timeout_at=NOW - timedelta(seconds=1))

        with _record_statements(session) as statements:
            assert expire_event_waits(session=session) == (0, 1, 0)

        # Ordered by the id, PostgreSQL walked the primary key through every finished task instance
        # (300,000 rows read for one call) instead of reading the waiting ones through ``ti_state``.
        [candidates] = [statement for statement in statements if "is_long_overdue" in statement]
        assert " ORDER BY task_instance.trigger_timeout, task_instance.id LIMIT " in candidates

    @mock.patch("airflow.events.waits.TIMEOUT_WINDOW_FACTOR", 2)
    @time_machine.travel(NOW, tick=False)
    def test_reads_its_candidates_with_one_query_however_many_there_are(self, park_task, session):
        for _ in range(5):
            park_task(timeout_at=NOW - timedelta(seconds=1))

        # All are left for later, and they are more than the two the call looks at.
        with count_queries() as queries:
            assert expire_event_waits(session=session, limit=1, state=EventReadingState()) == (0, 0, 0)

        assert sum(queries.values()) == 1

    @mock.patch("airflow.events.waits.with_row_locks", autospec=True, side_effect=with_row_locks)
    @time_machine.travel(NOW, tick=False)
    def test_timeouts_left_for_later_do_not_keep_less_overdue_ones_from_being_handled(
        self, mock_with_row_locks, park_task, session
    ):
        left_for_later = [park_task(type="push", timeout_at=NOW - timedelta(seconds=10)) for _ in range(3)]
        handled = [park_task(timeout_at=NOW - timedelta(seconds=1)) for _ in range(2)]
        state = EventReadingState()
        state.mark_read_to_end(PAIR, scan_started_at=NOW)

        # More are left for later than one call handles, and they come first.
        assert expire_event_waits(session=session, limit=2, state=state) == (0, 2, 0)

        assert mock_with_row_locks.call_count == 2
        for ti in (*left_for_later, *handled):
            session.refresh(ti)
        assert [ti.state for ti in left_for_later] == [TaskInstanceState.AWAITING_EVENT] * 3
        assert [ti.state for ti in handled] == [TaskInstanceState.SCHEDULED] * 2

    @mock.patch("airflow.events.waits.TIMEOUT_WINDOW_FACTOR", 3)
    @time_machine.travel(NOW, tick=False)
    def test_reads_as_many_candidates_as_the_window_factor_times_the_limit(self, park_task, session):
        for _ in range(5):
            park_task(type="push", timeout_at=NOW - timedelta(seconds=10))
        sixth = park_task(timeout_at=NOW - timedelta(seconds=2))
        seventh = park_task(timeout_at=NOW - timedelta(seconds=1))
        state = EventReadingState()
        state.mark_read_to_end(PAIR, scan_started_at=NOW)

        # Five are left for later, so the sixth is the last of the 3 * 2 that the call reads.
        assert expire_event_waits(session=session, limit=2, state=state) == (0, 1, 0)

        session.refresh(sixth)
        session.refresh(seventh)
        assert (sixth.state, seventh.state) == (TaskInstanceState.SCHEDULED, TaskInstanceState.AWAITING_EVENT)

    @time_machine.travel(NOW, tick=False)
    def test_a_long_overdue_timeout_is_ahead_of_every_timeout_that_can_be_left_for_later(
        self, park_task, session
    ):
        tis = sorted(
            (park_task(timeout_at=NOW - timedelta(seconds=1)) for _ in range(TIMEOUT_WINDOW_FACTOR + 1)),
            key=_get_id_text,
        )
        # The highest id: in the order of the ids, the call would not get to it.
        long_overdue = tis[-1]
        long_overdue.trigger_timeout = NOW - TIMEOUT_DEFERRAL_LIMIT - timedelta(seconds=1)
        session.flush()

        # The sweep whose state this is has not read the pair, so the others are left for later.
        assert expire_event_waits(session=session, limit=1, state=EventReadingState()) == (0, 1, 0)
        assert _get_resume_event(session, long_overdue) == build_timeout_payload()

    @pytest.mark.parametrize(
        ("is_pair_read_since", "time_passed"),
        [
            pytest.param(True, timedelta(0), id="their-pair-was-read-to-the-end"),
            pytest.param(False, TIMEOUT_DEFERRAL_LIMIT, id="they-became-long-overdue"),
        ],
    )
    @mock.patch("airflow.events.waits.with_row_locks", autospec=True, side_effect=with_row_locks)
    @time_machine.travel(NOW, tick=False)
    def test_as_many_timeouts_left_for_later_as_a_call_reads_keep_a_less_overdue_one_waiting(
        self, mock_with_row_locks, park_task, session, is_pair_read_since, time_passed
    ):
        ahead = [
            park_task(type="push", timeout_at=NOW - timedelta(seconds=10))
            for _ in range(TIMEOUT_WINDOW_FACTOR)
        ]
        behind = park_task(timeout_at=NOW - timedelta(seconds=1))
        state = EventReadingState()
        state.mark_read_to_end(PAIR, scan_started_at=NOW)

        assert expire_event_waits(session=session, limit=1, state=state) == (0, 0, 0)
        assert mock_with_row_locks.call_count == 0

        if is_pair_read_since:
            state.mark_read_to_end((SOURCE, "push"), scan_started_at=NOW)
        with time_machine.travel(NOW + time_passed, tick=False):
            counts = [expire_event_waits(session=session, limit=1, state=state) for _ in range(len(ahead))]
            session.refresh(behind)
            assert behind.state == TaskInstanceState.AWAITING_EVENT
            counts.append(expire_event_waits(session=session, limit=1, state=state))

        assert counts == [(0, 1, 0)] * (len(ahead) + 1)
        assert _get_resume_event(session, behind) == build_timeout_payload()

    @pytest.mark.parametrize(
        ("overdue", "expected_counts", "expected_log"),
        [
            pytest.param(
                TIMEOUT_DEFERRAL_LIMIT,
                (0, 1, 0),
                {
                    "event": "Left timeouts of waiting tasks for later; the events of their source and "
                    "type are not read to the end",
                    "log_level": "info",
                    "task_instances": 1,
                    "limit_seconds": 300.0,
                },
                id="for-as-long-as-a-timeout-is-left-for-later",
            ),
            pytest.param(
                TIMEOUT_DEFERRAL_LIMIT + timedelta(microseconds=1),
                (1, 1, 0),
                {
                    "event": "Handled timeouts of waiting tasks without the events of their source and "
                    "type read to the end",
                    "log_level": "warning",
                    "task_instances": 1,
                    "overdue_seconds": 300.0,
                },
                id="longer",
            ),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    def test_timeout_is_left_for_later_for_a_limited_time_only(
        self, park_task, session, caplog, overdue, expected_counts, expected_log
    ):
        park_task(created_at=PARKED_AT, timeout_at=NOW - overdue)
        _add_event(session, PARKED_AT + timedelta(minutes=1))
        # The sweep whose state this is has never read the pair, as one that fails on every run.
        state = EventReadingState()
        # A pair that the sweep has read: its timeout is handled either way and is not reported.
        park_task(type="push", timeout_at=NOW - overdue)
        state.mark_read_to_end((SOURCE, "push"), scan_started_at=NOW)

        assert expire_event_waits(session=session, state=state) == expected_counts
        assert expected_log in caplog
        assert [
            entry["event"] for entry in caplog.entries if "timeouts of waiting tasks" in entry["event"]
        ] == [expected_log["event"]]

    @time_machine.travel(NOW, tick=False)
    def test_timeouts_left_for_later_are_logged_at_most_once_a_minute(
        self, park_task, session, sweep_clock, caplog
    ):
        for _ in range(2):
            park_task(timeout_at=NOW - timedelta(seconds=1))
        state = EventReadingState()

        logged_after_each_call = []
        for now in (0.0, 59.0, 60.0):
            sweep_clock.now = now
            expire_event_waits(session=session, state=state)
            logged_after_each_call.append(
                [
                    entry["task_instances"]
                    for entry in caplog.entries
                    if entry["event"].startswith("Left timeouts of waiting tasks for later")
                ]
            )

        assert logged_after_each_call == [[2], [2], [2, 2]]

    @time_machine.travel(NOW, tick=False)
    def test_wait_is_read_from_the_database_not_from_the_session(self, park_task, session):
        ti = park_task(match={"pr_number": "42"}, timeout_at=NOW - timedelta(seconds=1))
        event = _add_event(session, PARKED_AT + timedelta(minutes=1), keys={"pr_number": "7"})
        held = _get_wait(session, ti)
        session.commit()
        # The task parked again, for other keys, while this session still holds the previous wait.
        with create_session(scoped=False) as other_session:
            other_session.get(EventWait, ti.id).match = {"pr_number": "7"}

        assert expire_event_waits(session=session) == (1, 0, 0)
        assert held.event_id == event.id

    @pytest.mark.parametrize("wait_state", ["missing", "resolved"])
    @pytest.mark.parametrize(
        "state", [None, EventReadingState()], ids=["without-state", "sweep-has-not-read-the-pair"]
    )
    @time_machine.travel(NOW, tick=False)
    def test_times_out_without_a_lookup_when_there_is_no_unresolved_wait(
        self, park_task, session, wait_state, state
    ):
        ti = park_task(timeout_at=NOW - timedelta(seconds=1), with_wait=wait_state != "missing")
        if wait_state == "resolved":
            _get_wait(session, ti).resolved_at = PARKED_AT
            session.flush()
        _add_event(session, PARKED_AT + timedelta(minutes=1))

        assert expire_event_waits(session=session, state=state) == (0, 1, 0)
        assert _get_resume_event(session, ti) == build_timeout_payload()

    @time_machine.travel(NOW, tick=False)
    def test_counts_a_task_that_cannot_be_resumed_on_its_own(self, park_task, session):
        unresumable = park_task(timeout_at=NOW - timedelta(seconds=1))
        # Stored kwargs that do not decode into a dict.
        unresumable.next_kwargs = {"__classname__": "not.allowed.Thing", "__version__": 1, "__data__": {}}
        timed_out = park_task(timeout_at=NOW - timedelta(seconds=1))
        session.flush()

        counts = expire_event_waits(session=session)

        assert counts == (0, 1, 1)
        session.refresh(unresumable)
        assert (unresumable.state, unresumable.next_method) == (TaskInstanceState.SCHEDULED, "__fail__")
        assert _get_resume_event(session, timed_out) == build_timeout_payload()

    @time_machine.travel(NOW, tick=False)
    def test_handles_at_most_limit_tasks_per_call(self, park_task, session):
        for _ in range(3):
            park_task(timeout_at=NOW - timedelta(seconds=1))

        assert expire_event_waits(session=session, limit=2) == (0, 2, 0)
        assert expire_event_waits(session=session, limit=2) == (0, 1, 0)

    @time_machine.travel(NOW, tick=False)
    def test_dag_run_id_restricts_the_timeouts_to_one_run(self, park_task, session):
        selected = park_task(timeout_at=NOW - timedelta(seconds=1))
        other = park_task(timeout_at=NOW - timedelta(seconds=1))

        counts = expire_event_waits(session=session, dag_run_id=selected.dag_run.id)

        assert counts == (0, 1, 0)
        assert _get_resume_event(session, selected) == build_timeout_payload()
        session.refresh(other)
        assert (other.state, other.next_kwargs) == (TaskInstanceState.AWAITING_EVENT, {"attempt": 1})

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @time_machine.travel(NOW, tick=False)
    def test_tasks_left_when_the_time_is_up_are_handled_by_a_later_call(self, park_task, session):
        for _ in range(3):
            park_task(timeout_at=NOW - timedelta(seconds=1))

        # time_machine does not move time.monotonic, so the time is up after the first task.
        assert [expire_event_waits(session=session) for _ in range(4)] == [
            (0, 1, 0),
            (0, 1, 0),
            (0, 1, 0),
            (0, 0, 0),
        ]

    @mock.patch("airflow.events.waits.with_row_locks", autospec=True, side_effect=with_row_locks)
    @time_machine.travel(NOW, tick=False)
    def test_locks_the_task_instances_one_at_a_time_and_skips_those_locked_elsewhere(
        self, mock_with_row_locks, park_task, session
    ):
        tis = [park_task(timeout_at=NOW - timedelta(seconds=1)) for _ in range(2)]

        assert expire_event_waits(session=session) == (0, 2, 0)
        assert (
            mock_with_row_locks.call_args_list
            == [mock.call(mock.ANY, of=TaskInstance, skip_locked=True, session=session)] * 2
        )
        locked_ids = [
            call.args[0].whereclause.compile().params["id_1"] for call in mock_with_row_locks.call_args_list
        ]
        assert sorted(locked_ids) == sorted(ti.id for ti in tis)

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @mock.patch("airflow.events.waits.with_row_locks", autospec=True, side_effect=with_row_locks)
    @time_machine.travel(NOW, tick=False)
    def test_task_instances_left_when_the_time_is_up_are_not_locked(
        self, mock_with_row_locks, park_task, session
    ):
        for _ in range(3):
            park_task(timeout_at=NOW - timedelta(seconds=1))

        assert expire_event_waits(session=session) == (0, 1, 0)
        assert mock_with_row_locks.call_count == 1

    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @mock.patch("airflow.events.waits.with_row_locks", autospec=True)
    @time_machine.travel(NOW, tick=False)
    def test_a_task_instance_locked_elsewhere_does_not_use_up_the_time(
        self, mock_with_row_locks, park_task, session
    ):
        for _ in range(2):
            park_task(timeout_at=NOW - timedelta(seconds=1))
        calls = itertools.count()

        def _skip_the_first_row(query, **kwargs):
            # Simulate SKIP LOCKED skipping the row, e.g. held by another scheduler.
            return query.where(false()) if next(calls) == 0 else with_row_locks(query, **kwargs)

        mock_with_row_locks.side_effect = _skip_the_first_row

        assert expire_event_waits(session=session) == (0, 1, 0)

    @pytest.mark.parametrize(
        ("seconds_per_reading", "expected_attempts"),
        [
            pytest.param(0.0, 5, id="while-the-time-lasts"),
            pytest.param(SWEEP_TIME_BUDGET, 2, id="once-the-time-is-up"),
        ],
    )
    @mock.patch("airflow.events.waits.with_row_locks", autospec=True)
    @time_machine.travel(NOW, tick=False)
    def test_as_many_task_instances_locked_elsewhere_as_the_limit_do_use_up_the_time(
        self, mock_with_row_locks, park_task, session, sweep_clock, seconds_per_reading, expected_attempts
    ):
        for _ in range(5):
            park_task(timeout_at=NOW - timedelta(seconds=1))
        sweep_clock.step = seconds_per_reading
        # As SKIP LOCKED does for a row that another transaction holds.
        mock_with_row_locks.side_effect = lambda query, **kwargs: query.where(false())

        assert expire_event_waits(session=session, limit=2) == (0, 0, 0)
        assert mock_with_row_locks.call_count == expected_attempts

    @pytest.mark.backend("postgres", "mysql")
    @mock.patch("airflow.events.waits.SWEEP_TIME_BUDGET", 0.0)
    @time_machine.travel(NOW, tick=False)
    def test_another_transaction_can_handle_the_task_instances_a_call_did_not_get_to(
        self, park_task, session
    ):
        tis = [park_task(timeout_at=NOW - timedelta(seconds=1)) for _ in range(2)]
        # Other connections only see what is committed.
        session.commit()

        # Not committed, so this call still holds the lock of the one task instance it handled.
        assert expire_event_waits(session=session) == (0, 1, 0)
        with create_session(scoped=False) as other_session:
            assert expire_event_waits(session=other_session) == (0, 1, 0)
        session.commit()

        for ti in tis:
            session.refresh(ti)
        assert [ti.state for ti in tis] == [TaskInstanceState.SCHEDULED] * 2

    @mock.patch("airflow.events.waits.with_row_locks", autospec=True)
    @time_machine.travel(NOW, tick=False)
    def test_a_task_instance_that_stopped_waiting_before_it_was_locked_is_left_alone(
        self, mock_with_row_locks, park_task, session
    ):
        ti = park_task(timeout_at=NOW - timedelta(seconds=1))
        ti_id = ti.id
        session.commit()

        def _mark_success_before_locking(query, **kwargs):
            with create_session(scoped=False) as other_session:
                other_session.get(TaskInstance, ti_id).state = TaskInstanceState.SUCCESS
            return with_row_locks(query, **kwargs)

        mock_with_row_locks.side_effect = _mark_success_before_locking

        assert expire_event_waits(session=session) == (0, 0, 0)
        session.refresh(ti)
        assert (ti.state, ti.next_kwargs) == (TaskInstanceState.SUCCESS, {"attempt": 1})

    @time_machine.travel(NOW, tick=False)
    def test_no_timed_out_task_costs_one_query(self, park_task, session):
        park_task(timeout_at=NOW + timedelta(seconds=1))

        with count_queries() as queries:
            assert expire_event_waits(session=session) == (0, 0, 0)

        assert sum(queries.values()) == 1


SIM_START = NOW
SIM_PAIRS = [PAIR, (SOURCE, "push"), ("gitlab", "pipeline.finished")]
# Hardly ever more than one task waits for this pair, so the sweep reads it from the park of that task.
SIM_LONELY_PAIR = ("gitlab", "merge_request.merged")
# Nothing happens to this pair but what ``_WaitSimulation._plan_slow_pair`` plans, so the last sweep
# before the scheduler is away reads it as planned.
SIM_SLOW_PAIR = ("gitlab", "deployment.finished")
SIM_REPOS = ["apache/airflow", "apache/spark"]
SIM_PR_NUMBERS = ["7", "42"]
SIM_SWEEP_FATES = ["applies every match", "leaves matches out", "fails", "is followed by a restart"]
SIM_LONG_PAGES = ["none", "none", "any", "first of a later pair", "last of a pair"]
SIM_NEVER = datetime.max.replace(tzinfo=UTC)
SIM_TASKS_PER_RUN = 40
# Small, so that scans of several pages, the page cap and the time budget come into play with few events.
SIM_PAGE_SIZE = 3
SIM_PAGES_PER_TICK = 2


@pytest.fixture
def park_task_of_shared_run(dag_maker, session) -> ParkTask:
    """
    Return a function that parks task instances as ``park_task`` does, many of them per Dag run.

    Creating a Dag run takes far longer than parking a task instance, and a simulation parks
    hundreds of them.
    """
    with dag_maker(dag_id="event_waiters", session=session):
        for index in range(SIM_TASKS_PER_RUN):
            EmptyOperator(task_id=f"wait_{index}")
    run_numbers = itertools.count()
    not_parked: list[TaskInstance] = []

    def _park_task(
        *,
        match: dict,
        match_after: datetime,
        created_at: datetime,
        source: str,
        type: str,
        timeout_at: datetime | None,
    ) -> TaskInstance:
        if not not_parked:
            run = dag_maker.create_dagrun(
                run_id=f"run-{next(run_numbers)}", logical_date=None, run_after=RUN_AFTER, session=session
            )
            not_parked.extend(run.get_task_instances(session=session))
        ti = not_parked.pop()
        ti.state = TaskInstanceState.AWAITING_EVENT
        ti.next_method = "execute_complete"
        ti.next_kwargs = {"attempt": 1}
        ti.trigger_timeout = timeout_at
        session.add(
            EventWait(
                ti_id=ti.id,
                source=source,
                type=type,
                match=match,
                match_after=match_after,
                created_at=created_at,
            )
        )
        session.flush()
        return ti

    return _park_task


class _SimBounds(NamedTuple):
    """
    The largest values of the four times that the module docstring of ``airflow.events.waits`` adds up.

    ``clock_error`` is that of an API server against the scheduler, whose clock is the reference:
    two API servers differ by up to twice as much.
    """

    clock_error: timedelta
    event_commit: timedelta
    wait_commit: timedelta
    scan: timedelta


class _SimAbsence(NamedTuple):
    """What the last sweep before the scheduler is away for long does, and the first sweep after."""

    fate_before: str
    fate_after: str
    long_page_after: str


# The first leaves behind a reading state that the slow pair needs the whole overlap of, and comes
# back to a scan that is stopped inside that overlap. The second leaves behind matches it has not
# applied, and comes back to a sweep that fails after it has read far past what it matched.
SIM_ABSENCES = [
    _SimAbsence("applies every match", "applies every match", "first of the slow pair"),
    _SimAbsence("applies no match", "fails", "none"),
]


class _SimEvent(NamedTuple):
    pair: tuple[str, str]
    keys: dict[str, str]
    received_at: datetime


class _SimWait(NamedTuple):
    number: int
    pair: tuple[str, str]
    match: dict[str, str]
    match_after: datetime
    created_at: datetime
    timeout_at: datetime | None


class _SimRandom(random.Random):
    def draw_time(self, low: float, high: float) -> timedelta:
        """Draw a time between ``low`` and ``high`` seconds, in whole milliseconds."""
        return timedelta(milliseconds=self.randint(round(low * 1000), round(high * 1000)))

    def draw_time_up_to(self, longest: timedelta) -> timedelta:
        """Draw a time that is often none at all, or the longest there can be."""
        kind = self.random()
        if kind < 0.3:
            return longest
        if kind < 0.45:
            return timedelta(0)
        return self.draw_time(0, longest.total_seconds())


class _WaitSimulation:
    """
    Producers, parking tasks and one scheduler, played in one session on the scheduler's clock.

    A row is visible to the scheduler from the moment it is inserted, which is later than the time
    it carries: an event is registered and a task parks at one time, read from the clock of an API
    server, and the transaction commits at another. What happens at a later time is on the agenda.
    The scheduler is not: its sweeps read page after page, and while they do, time passes and rows
    appear. Of two things that happen at the same instant, the row is stored before the scheduler
    reads.

    Most of what happens is drawn at random. The schedules that the claim only just holds for are
    planned: the scheduler is away for minutes as ``SIM_ABSENCES`` has it, ``_plan_slow_pair``
    says what happens around its last sweep before that, and
    ``_plan_ticket_that_parks_right_before_its_event`` has tasks park for an event that was
    received as long before as it can be without their lookup finding it.

    The simulation keeps its own record of what it stored and tells from that record alone which
    events a wait can be resumed with. It asserts that a task is resumed at most once, and only
    with an event its wait can be resumed with; that it gets the timeout error only when no such
    event is stored; that the scheduler never holds a reading state from which the next scan would
    not read such an event of a waiting task; that no task waits for a stored event once nothing
    new arrives and the sweeps run undisturbed; and that no timeout is left for longer than
    ``TIMEOUT_DEFERRAL_LIMIT``.

    The world, the timetable of the scheduler and what happens inside one sweep are drawn from
    three generators. How many pages a sweep reads and how many matches it finds depends on the
    code under test, and drawn from one generator, a change of that code would change the world
    it is tested in.
    """

    def __init__(
        self,
        seed: int,
        bounds: _SimBounds,
        *,
        session,
        park_task: ParkTask,
        sweep_clock: _SweepClock,
        traveller: time_machine.Traveller,
        select_event_page: mock.Mock,
        submit_event: mock.Mock,
    ) -> None:
        self._random = _SimRandom(f"world {seed} of {bounds}")
        self._scheduler_random = _SimRandom(f"scheduler {seed} of {bounds}")
        self._sweep_random = _SimRandom()
        self._bounds = bounds
        self._session = session
        self._park_task = park_task
        self._sweep_clock = sweep_clock
        self._traveller = traveller
        select_event_page.side_effect = self._let_time_pass_before_page
        submit_event.side_effect = self._check_resumption
        self._now = SIM_START
        # Three API servers: the slowest clock there can be, the fastest, and one in between.
        self._clock_errors = [
            -bounds.clock_error,
            bounds.clock_error,
            self._random.draw_time(-bounds.clock_error.total_seconds(), bounds.clock_error.total_seconds()),
        ]
        self._agenda: list[tuple[datetime, int, Callable[[], object]]] = []
        self._agenda_numbers = itertools.count()
        self._event_ids = itertools.count(1)
        self._wait_numbers = itertools.count()
        self._tickets = itertools.count()
        self._is_quiet = False
        self._events: dict[int, _SimEvent] = {}
        self._waits: dict[UUID, _SimWait] = {}
        self._resumed: set[UUID] = set()
        self._notes: list[tuple[str, str]] = []
        self._state = EventReadingState()
        self._is_last_look = False
        # How long before the last event the scheduler had read of its pair the event of a wait
        # was received, at most: of a wait that a sweep matched, and of one resumed at its timeout.
        self._most_overlap_needed = {"sweep": timedelta(0), "last look": timedelta(0)}
        self._scan_time_left: timedelta | None = None
        self._pairs_of_pages: list[tuple[str, str]] = []
        self._longest_page_time = timedelta(0)
        self._long_page = "none"
        self._long_page_number = 0
        self._long_page_time = timedelta(0)
        self._last_sweep_at = SIM_START
        self._absences = iter(SIM_ABSENCES)
        self._num_absences = 0
        # Something always waits for the slow pair, so every sweep reads it.
        self._park(SIM_SLOW_PAIR, {"ticket": "never"}, SIM_START, None)
        self._plan_absence()
        self._next_sweep_at = self._draw_next_sweep_time()
        self._next_timeout_check_at = SIM_START + self._scheduler_random.draw_time(1, 30)
        self._schedule(SIM_START, self._generate_traffic)

    def run(self) -> None:
        """Take turns until the scheduler is back from the last time it is away for long."""
        while self._num_absences < len(SIM_ABSENCES):
            self._take_turn()

    def finish(self) -> None:
        """Let what is under way arrive and the scheduler catch up, and check what must hold then."""
        self._is_quiet = True
        while self._agenda:
            self._take_turn()
        quiet_time = 2 * WATERMARK_OVERLAP + self._bounds.event_commit + self._bounds.wait_commit
        num_sweeps = 2 * (quiet_time // timedelta(seconds=30))
        quiet_until = self._now + num_sweeps * timedelta(seconds=30)
        # Nothing looks at timeouts during the quiet time, and no sweep reads anything after it.
        # Two tasks wait for an event that is never registered, with a timeout that is just long
        # overdue when timeouts are looked at again, and one that is not. A third task parks after
        # the last sweep: only the last look at its timeout can find its event.
        parked_at = quiet_until + timedelta(seconds=1)
        timeout_at = parked_at + self._bounds.wait_commit + timedelta(seconds=1)
        self._park(SIM_PAIRS[0], {"ticket": "never"}, self._now, timeout_at)
        self._park(SIM_PAIRS[0], {"ticket": "never"}, self._now, timeout_at + timedelta(seconds=30))
        self._plan_ticket_that_parks_right_before_its_event(parked_at, timeout_at)
        for _ in range(num_sweeps):
            self._let_time_pass(timedelta(seconds=30))
            self._sweep("applies every match", time_allowed=timedelta(0))
        missed = [
            wait for ti_id in self._get_waiting() if self._find_eligible_events(wait := self._waits[ti_id])
        ]
        assert not missed, self._explain(
            "tasks still wait although an event they can be resumed with is stored", *missed
        )
        # Otherwise this run has not played the schedules that the overlap is just long enough for.
        assert min(self._most_overlap_needed.values()) > WATERMARK_OVERLAP - timedelta(seconds=1), (
            self._most_overlap_needed
        )

        # A scheduler whose sweep never reads anything handles a timeout once it is long overdue.
        self._state = EventReadingState()
        self._let_time_pass(timeout_at + TIMEOUT_DEFERRAL_LIMIT + timedelta(seconds=1) - self._now)
        self._handle_every_timeout()
        overdue = self._get_timed_out_waits(self._now - TIMEOUT_DEFERRAL_LIMIT)
        assert not overdue, self._explain("tasks still wait long after their timeout", *overdue)

        # Once a sweep has read every pair to its end, no timeout is left for later.
        self._sweep("applies every match", time_allowed=timedelta(0))
        self._handle_every_timeout()
        overdue = self._get_timed_out_waits(self._now)
        assert not overdue, self._explain("tasks still wait after their timeout", *overdue)

    def _take_turn(self) -> None:
        """Do the next thing on the agenda, or what the scheduler does when that is due first."""
        if self._agenda and self._agenda[0][0] <= min(self._next_sweep_at, self._next_timeout_check_at):
            self._take_from_agenda()
        elif self._next_sweep_at <= self._next_timeout_check_at:
            self._move_to(self._next_sweep_at)
            self._run_sweep()
        else:
            self._move_to(self._next_timeout_check_at)
            self._handle_timeouts()
            self._next_timeout_check_at = self._now + self._scheduler_random.draw_time(1, 30)

    def _schedule(self, when: datetime, action: Callable[[], object]) -> None:
        heapq.heappush(self._agenda, (when, next(self._agenda_numbers), action))

    def _take_from_agenda(self) -> None:
        when, _, action = heapq.heappop(self._agenda)
        self._move_to(when)
        action()

    def _move_to(self, when: datetime) -> None:
        # The scheduler can be late for its own turn, as a sweep takes time.
        if when > self._now:
            self._now = when
            self._traveller.move_to(when)
            self._sweep_clock.now = (when - SIM_START).total_seconds()

    def _let_time_pass(self, duration: timedelta) -> None:
        until = self._now + duration
        while self._agenda and self._agenda[0][0] <= until:
            self._take_from_agenda()
        self._move_to(until)

    # What the invariants are checked against, and what a failure tells.

    def _is_eligible(self, event: _SimEvent, wait: _SimWait) -> bool:
        return (
            event.pair == wait.pair
            and event.received_at > wait.match_after
            and all(event.keys.get(name) == expected for name, expected in wait.match.items())
        )

    def _find_eligible_events(self, wait: _SimWait) -> list[int]:
        return [event_id for event_id, event in self._events.items() if self._is_eligible(event, wait)]

    def _find_events_after(self, pair: tuple[str, str], start: datetime | EventPosition) -> list[int]:
        """Return the stored events that a scan of ``pair`` reads from where ``iter_event_pages`` starts it."""
        after = start if isinstance(start, EventPosition) else (start, math.inf)
        return [
            event_id
            for event_id, event in self._events.items()
            if event.pair == pair and (event.received_at, event_id) > after
        ]

    def _get_waiting(self) -> set[UUID]:
        waiting = set(
            self._session.scalars(
                select(TaskInstance.id).where(TaskInstance.state == TaskInstanceState.AWAITING_EVENT)
            )
        )
        assert waiting == self._waits.keys() - self._resumed
        return waiting

    def _get_timed_out_waits(self, before: datetime) -> list[_SimWait]:
        return [
            wait
            for ti_id in self._get_waiting()
            if (wait := self._waits[ti_id]).timeout_at is not None and wait.timeout_at < before
        ]

    def _check_resumption(self, event, *, task_instance: TaskInstance, session) -> None:
        """Check a resumption at the moment ``airflow.events.waits`` makes it, then make it."""
        wait = self._waits[task_instance.id]
        assert task_instance.id not in self._resumed, self._explain("resumed twice", wait)
        self._resumed.add(task_instance.id)
        if event.payload == build_timeout_payload():
            self._note(f"wait {wait.number}", "resumed with the timeout error")
            assert wait.timeout_at is not None
            assert wait.timeout_at < self._now
            assert not self._find_eligible_events(wait), self._explain(
                "timed out although an event is stored", wait
            )
        else:
            event_id = event.payload["id"]
            self._note(f"wait {wait.number}", f"resumed with event {event_id}")
            assert self._is_eligible(self._events[event_id], wait), self._explain(
                "resumed with a wrong event", wait
            )
            if self._is_last_look:
                self._record_overlap_needed("last look", wait.pair, event_id)
        handle_event_submit(event, task_instance=task_instance, session=session)

    def _check_reading_state(self) -> None:
        """Check that the next scan of every pair reads the events its waiting tasks can be resumed with."""
        waiting = [self._waits[ti_id] for ti_id in self._waits.keys() - self._resumed]
        for pair in {wait.pair for wait in waiting}:
            waits = [wait for wait in waiting if wait.pair == pair]
            oldest_park = min(wait.created_at for wait in waits)
            start = self._state.get_scan_start(pair, not_before=oldest_park - WATERMARK_OVERLAP)
            read = set(self._find_events_after(pair, start))
            skipped = [wait for wait in waits if not read.issuperset(self._find_eligible_events(wait))]
            assert not skipped, self._explain(
                f"the next scan does not read an event a task can be resumed with: it starts at {start}",
                *skipped,
            )

    def _record_overlap_needed(self, reader: str, pair: tuple[str, str], event_id: int) -> None:
        position = self._state.get_position(pair)
        received_at = self._events[event_id].received_at
        if position is not None and (received_at, event_id) <= position:
            self._most_overlap_needed[reader] = max(
                self._most_overlap_needed[reader], position.received_at - received_at
            )

    def _tell(self, when: datetime) -> str:
        return f"{(when - SIM_START).total_seconds():+.3f} s"

    def _note(self, subject: str, text: str) -> None:
        self._notes.append((subject, f"{self._tell(self._now)}: {subject} {text}"))

    def _explain(self, problem: str, *waits: _SimWait) -> str:
        """Tell what happened to waits, to the events they can be resumed with and to their pairs."""
        lines = [problem]
        for wait in waits:
            eligible = self._find_eligible_events(wait)
            own = {f"wait {wait.number}", *(f"event {event_id}" for event_id in eligible)}
            first = next(
                (index for index, (subject, _) in enumerate(self._notes) if subject in own), len(self._notes)
            )
            timeout = "no timeout" if wait.timeout_at is None else f"timeout {self._tell(wait.timeout_at)}"
            lines += [
                "",
                f"wait {wait.number} of {wait.pair} for {wait.match}: match_after "
                f"{self._tell(wait.match_after)}, created_at {self._tell(wait.created_at)}, {timeout}; "
                f"it can be resumed with the events {eligible}",
            ]
            lines += [
                text
                for subject, text in self._notes[first:]
                if subject in own or subject == f"pair {wait.pair}"
            ]
        return "\n".join(lines)

    # The world: events are registered and tasks park.

    def _generate_traffic(self) -> None:
        if self._is_quiet:
            return
        kind = self._random.choices(
            ["events", "wait", "ticket", "late ticket"],
            weights=[3, 1, 6, 1] if self._is_scheduler_leaving() else [5, 2, 3, 1],
        )[0]
        if kind == "events":
            pair = self._draw_pair()
            # Registered at the same time by the same clock, and stored one by one.
            clock_error = self._random.choice(self._clock_errors)
            for _ in range(self._random.choice([1, 1, 1, 2, 3])):
                self._register_event(pair, self._draw_keys(), clock_error=clock_error)
        elif kind == "wait":
            pair = self._draw_pair()
            keys = self._draw_keys()
            match = {name: keys[name] for name in keys if self._random.random() < 0.6}
            timeout_at = self._now + self._random.draw_time(5, 200) if self._random.random() < 0.5 else None
            self._park(pair, match, self._draw_match_after(pair), timeout_at)
        elif kind == "ticket":
            self._plan_ticket()
        else:
            self._plan_ticket_that_parks_right_before_its_event(self._now + self._bounds.event_commit, None)
        self._schedule(self._now + self._draw_traffic_gap(), self._generate_traffic)

    def _draw_traffic_gap(self) -> timedelta:
        since_sweep = self._now - self._last_sweep_at
        until_sweep = self._next_sweep_at - self._now
        if since_sweep > timedelta(seconds=20) and until_sweep > timedelta(seconds=45):
            # Little happens while the scheduler is away for long, and more right before it is back.
            return min(self._random.draw_time(5, 40), until_sweep - self._random.draw_time(0, 25))
        return self._random.draw_time(0.1, 4)

    def _draw_pair(self) -> tuple[str, str]:
        return self._random.choices(SIM_PAIRS, weights=[6, 3, 1])[0]

    def _draw_keys(self) -> dict[str, str]:
        keys = {"repo": self._random.choice(SIM_REPOS)}
        if self._random.random() < 0.5:
            keys["pr_number"] = self._random.choice(SIM_PR_NUMBERS)
        return keys

    def _draw_match_after(self, pair: tuple[str, str]) -> datetime:
        kind = self._random.random()
        stored = [event.received_at for event in self._events.values() if event.pair == pair]
        if kind < 0.3 and stored:
            # As in a wait that follows one this event resolved: the event itself is too early.
            return self._random.choice(stored[-5:])
        if kind < 0.4:
            return self._now + self._random.draw_time(0, 5)
        return self._now - self._random.draw_time(0, 120)

    def _plan_ticket(self) -> None:
        """Plan the waits of a few tasks and the one event they can be resumed with, close to a sweep."""
        pair = self._draw_pair()
        keys = {"ticket": str(next(self._tickets)), "repo": self._random.choice(SIM_REPOS)}
        match = dict(keys) if self._random.random() < 0.3 else {"ticket": keys["ticket"]}
        wait_commit = self._random.draw_time_up_to(self._bounds.wait_commit)
        event_commit = self._random.draw_time_up_to(self._bounds.event_commit)
        parked_at = self._now + self._random.draw_time(0, 30)
        # What the last sweep before the scheduler is away has not compared stays so for long.
        is_left_behind = self._is_scheduler_leaving() and self._random.random() < 0.8
        sweep_at = self._leaves_at if is_left_behind else self._next_sweep_at
        if sweep_at - wait_commit < parked_at and (is_left_behind or self._random.random() < 0.5):
            # That sweep starts while the wait commits.
            parked_at = max(self._now, sweep_at - self._random.draw_time(0, wait_commit.total_seconds()))
        match_after = parked_at - self._random.draw_time(1, 300)
        if self._random.random() < 0.3:
            # An event of the same ticket that was received too early.
            match_after = self._register_event(pair, keys) + self._random.choice(
                [timedelta(0), self._random.draw_time(0, 3)]
            )
        stored_at = self._random.choice(
            [
                parked_at - self._random.draw_time(0, 5),
                parked_at + self._random.draw_time(0, 2),
                parked_at + self._random.draw_time(0, 2),
                parked_at + wait_commit + self._random.draw_time(-2, 2),
                sweep_at + self._random.draw_time(0, 3),
                parked_at + self._random.draw_time(0, 60),
                parked_at + self._random.draw_time(0, 200),
            ]
        )
        if is_left_behind:
            stored_at = sweep_at + self._random.draw_time(-2, 3)
        registered_at = max(stored_at - event_commit, self._now)
        stored_at = registered_at + event_commit
        timeout_at = self._random.choice(
            [
                None,
                None,
                parked_at + self._random.draw_time(10, 150),
                parked_at + wait_commit + self._random.draw_time(0, 5),
                stored_at + self._random.draw_time(-3, 6),
            ]
        )
        if is_left_behind:
            # A timeout would have the scheduler look for the event while it is away.
            timeout_at = None
        self._schedule(parked_at, partial(self._park, pair, match, match_after, timeout_at, wait_commit))
        # Other tasks that wait for the same event.
        for _ in range(self._random.choice([0, 0, 1, 2])):
            self._schedule(
                parked_at + self._random.draw_time(0, 10),
                partial(self._park, pair, match, match_after, timeout_at),
            )
        self._schedule(registered_at, partial(self._register_event, pair, keys, commit_time=event_commit))
        if self._random.random() < 0.2:
            self._schedule(
                registered_at + self._random.draw_time(0, 30), partial(self._register_event, pair, keys)
            )

    def _plan_slow_pair(self) -> None:
        """
        Plan what happens to the slow pair around the last sweep before the scheduler is away.

        That sweep reads the pair in two pages. It loads the waits after the first, and the second
        takes as long as a scan can. The last event it reads is registered at the very end of the
        scan, by the fastest clock. In between, three tasks become visible that have parked as long
        before as they can.

        Two of them wait for an event that was registered by the slowest clock, committed as slowly
        as it can and was stored right after the tasks had looked for it. A scan that starts an
        overlap before the last event read starts a moment before that event. One of the two tasks
        has a timeout that passes while the scheduler is away, so the last look at it reads from
        there; the other waits for the next sweep.

        The third task waits for an event of the second page: a later scan that is stopped after
        its first page has not read up to it again. A fourth task is visible before the sweep and
        waits for an event of the first page, which is stored right before the sweep: the sweep is
        the one that finds this match, and may not apply it. One more event is stored while the
        scheduler is away: a scan that reads on to it is more than an overlap past the others.

        Where the bounds leave no time for a scan or a commit, some of this happens at once or
        right after the sweep, and the overlap is needed all the same.
        """
        draw = self._scheduler_random
        slowest, fastest = -self._bounds.clock_error, self._bounds.clock_error
        overlap_ticket, first_page_ticket, second_page_ticket = (
            {"ticket": str(next(self._tickets))} for _ in range(3)
        )
        parked_at = self._leaves_at - self._bounds.wait_commit + draw.draw_time(0.001, 0.2)
        registered_at = parked_at + draw.draw_time(0.001, 0.2) - self._bounds.event_commit
        match_after = registered_at - self._bounds.clock_error - draw.draw_time(0.001, 300)
        # Before the last event of the sweep is registered, however little time a scan takes.
        filled_at = self._leaves_at - timedelta(seconds=0.25)
        read_until = self._leaves_at + self._bounds.scan
        park = partial(self._park, SIM_SLOW_PAIR)
        register = partial(self._register_event, SIM_SLOW_PAIR, commit_time=timedelta(0))
        self._schedule(
            registered_at,
            partial(register, overlap_ticket, clock_error=slowest, commit_time=self._bounds.event_commit),
        )
        for timeout_at in (self._leaves_at + draw.draw_time(20, 100), None):
            self._schedule(
                parked_at, partial(park, overlap_ticket, match_after, timeout_at, self._bounds.wait_commit)
            )
        self._schedule(
            parked_at, partial(park, second_page_ticket, match_after, None, self._bounds.wait_commit)
        )
        self._schedule(
            self._leaves_at - timedelta(seconds=1),
            partial(park, first_page_ticket, match_after, None, timedelta(0)),
        )
        for keys in [first_page_ticket, *[{}] * (SIM_PAGE_SIZE - 2)]:
            self._schedule(filled_at, partial(register, keys, clock_error=slowest))
        self._schedule(filled_at, partial(register, second_page_ticket, clock_error=fastest))
        self._schedule(read_until - draw.draw_time(0.001, 0.2), partial(register, {}, clock_error=fastest))
        self._schedule(read_until + 1.5 * WATERMARK_OVERLAP, partial(register, {}, clock_error=slowest))

    def _plan_ticket_that_parks_right_before_its_event(
        self, parked_at: datetime, timeout_at: datetime | None
    ) -> None:
        """
        Plan a wait and its event so that the event is received as long before the park as it can be.

        The event is registered by the slowest clock, commits as slowly as it can and is stored
        right after the task has looked for it. The task parks by the fastest clock, for a pair
        that nothing else waits for: a scan of that pair starts an overlap before the park, and so
        does the last look at the timeout of a wait whose pair no sweep has read.
        """
        keys = {"ticket": str(next(self._tickets))}
        registered_at = parked_at + self._random.draw_time(0.001, 0.2) - self._bounds.event_commit
        match_after = registered_at - self._bounds.clock_error - self._random.draw_time(0.001, 300)
        self._schedule(
            parked_at,
            partial(
                self._park,
                SIM_LONELY_PAIR,
                keys,
                match_after,
                timeout_at,
                clock_error=self._bounds.clock_error,
            ),
        )
        self._schedule(
            registered_at,
            partial(
                self._register_event,
                SIM_LONELY_PAIR,
                keys,
                clock_error=-self._bounds.clock_error,
                commit_time=self._bounds.event_commit,
            ),
        )

    def _register_event(
        self,
        pair: tuple[str, str],
        keys: dict[str, str],
        *,
        clock_error: timedelta | None = None,
        commit_time: timedelta | None = None,
    ) -> datetime:
        """Take the request that registers an event; the event is stored when its transaction commits."""
        if clock_error is None:
            clock_error = self._random.choice(self._clock_errors)
        if commit_time is None:
            commit_time = self._random.draw_time_up_to(self._bounds.event_commit)
        received_at = self._now + clock_error
        # The id is allotted now, as a sequence does it: an event can be stored after one with a
        # higher id.
        event_id = next(self._event_ids)
        self._note(
            f"event {event_id}",
            f"registered with {keys}, received_at {self._tell(received_at)}, commits in {commit_time}",
        )
        self._schedule(self._now + commit_time, partial(self._store_event, event_id, pair, keys, received_at))
        return received_at

    def _store_event(
        self, event_id: int, pair: tuple[str, str], keys: dict[str, str], received_at: datetime
    ) -> None:
        _add_event(self._session, received_at, keys=keys, source=pair[0], type=pair[1], event_id=event_id)
        self._events[event_id] = _SimEvent(pair, keys, received_at)
        self._note(f"event {event_id}", "stored")

    def _park(
        self,
        pair: tuple[str, str],
        match: dict[str, str],
        match_after: datetime,
        timeout_at: datetime | None,
        commit_time: timedelta | None = None,
        *,
        clock_error: timedelta | None = None,
    ) -> None:
        """Take the request that parks a task; the task waits from when its transaction commits."""
        if clock_error is None:
            clock_error = self._random.choice(self._clock_errors)
        if commit_time is None:
            commit_time = self._random.draw_time_up_to(self._bounds.wait_commit)
        wait = _SimWait(
            next(self._wait_numbers), pair, match, match_after, self._now + clock_error, timeout_at
        )
        lookup = EventWait(source=pair[0], type=pair[1], match=match, match_after=match_after)
        event = find_matching_event(lookup, session=self._session)
        if event is not None:
            assert self._is_eligible(self._events[event.id], wait), self._explain(
                f"parking found the wrong event {event.id}", wait
            )
            return
        self._note(f"wait {wait.number}", f"looked for an event and found none, commits in {commit_time}")
        assert not self._find_eligible_events(wait), self._explain(
            "parking found no event although one is stored", wait
        )
        self._schedule(self._now + commit_time, partial(self._store_wait, wait))

    def _store_wait(self, wait: _SimWait) -> None:
        ti = self._park_task(
            match=wait.match,
            match_after=wait.match_after,
            created_at=wait.created_at,
            source=wait.pair[0],
            type=wait.pair[1],
            timeout_at=wait.timeout_at,
        )
        self._waits[ti.id] = wait
        self._note(f"wait {wait.number}", "stored")

    # The scheduler.

    def _plan_absence(self) -> None:
        """Decide on the last sweep before the scheduler is next away for long, if it is once more."""
        absence = next(self._absences, None)
        self._leaves_at = SIM_NEVER
        if absence is not None:
            self._absence = absence
            # Not before what is planned for that sweep can have been registered.
            self._leaves_at = self._now + max(
                self._scheduler_random.draw_time(45, 80),
                self._bounds.event_commit + self._bounds.wait_commit,
            )
            self._plan_slow_pair()

    def _is_scheduler_leaving(self) -> bool:
        return timedelta(0) < self._leaves_at - self._now < timedelta(seconds=25)

    def _draw_next_sweep_time(self) -> datetime:
        draw = self._scheduler_random
        gap = draw.draw_time(10, 60) if draw.random() < 0.1 else draw.draw_time(0.2, 6)
        return min(self._now + gap, self._leaves_at)

    def _run_sweep(self) -> None:
        draw = self._scheduler_random
        was_away = self._now - self._last_sweep_at > 2 * WATERMARK_OVERLAP
        is_leaving = self._now >= self._leaves_at
        fate = draw.choices(SIM_SWEEP_FATES, weights=[67, 18, 12, 3])[0]
        self._longest_page_time = draw.choice([timedelta(0), draw.draw_time(0, 0.3)])
        self._long_page = draw.choice(SIM_LONG_PAGES)
        self._long_page_number = draw.randint(0, 5)
        self._long_page_time = draw.choice([draw.draw_time(0.5, 3), self._bounds.scan])
        if is_leaving:
            fate, self._long_page = self._absence.fate_before, "last of the slow pair"
        if was_away:
            fate, self._long_page = self._absence.fate_after, self._absence.long_page_after
        if is_leaving or was_away:
            # As ``_plan_slow_pair`` has it: one page takes as long as a scan can, the others no time.
            self._longest_page_time, self._long_page_time = timedelta(0), self._bounds.scan
        # The last sweep before the scheduler is away starts on time.
        time_allowed = self._bounds.scan if is_leaving else self._leaves_at - self._now
        self._sweep(fate, time_allowed=min(time_allowed, self._bounds.scan))
        if fate == "is followed by a restart":
            self._state = EventReadingState()
        self._last_sweep_at = self._now
        if was_away:
            self._num_absences += 1
            self._plan_absence()
        self._next_sweep_at = self._draw_next_sweep_time()
        if is_leaving:
            # Away for longer than it takes for a position to be settled.
            self._leaves_at = SIM_NEVER
            self._next_sweep_at = self._now + draw.draw_time(125, 420)

    def _sweep(self, fate: str, *, time_allowed: timedelta) -> None:
        """Do what ``SchedulerJobRunner.resolve_event_waits`` does."""
        state = self._state.copy()
        started_at = self._now
        self._sweep_random = _SimRandom(self._scheduler_random.getrandbits(64))
        self._pairs_of_pages = []
        self._scan_time_left = time_allowed
        try:
            matches = find_wait_matches(session=self._session, state=state)
        finally:
            self._scan_time_left = None
        assert self._now - started_at <= self._bounds.scan
        for match in matches:
            self._record_overlap_needed("sweep", match.pair, match.event_id)
        # A sweep that fails has applied the matches of the chunks it got through, if any.
        share_left_out = {
            "leaves matches out": 0.5,
            "applies no match": 1.0,
            "fails": self._sweep_random.choice([0.5, 1.0]),
        }.get(fate, 0.0)
        # Drawn in an order that does not depend on the order the database returned the waits in.
        left_out = {
            match.ti_id
            for match in sorted(matches, key=lambda match: self._waits[match.ti_id].number)
            if self._sweep_random.random() < share_left_out
        }
        resumed, unresumable = resume_matched_waits(
            [match for match in matches if match.ti_id not in left_out], session=self._session
        )
        assert not unresumable
        not_applied = [self._waits[match.ti_id] for match in matches if match.ti_id not in resumed | left_out]
        assert not not_applied, self._explain("a match could not be applied", *not_applied)
        # A sweep that fails does not get here, wherever it failed: the scheduler keeps the
        # reading state it had.
        if fate != "fails":
            for match in matches:
                if match.ti_id not in resumed:
                    state.move_back_before(match.pair, match.position)
            self._state = state
        self._note_sweep(started_at, fate, matches, left_out)
        self._check_reading_state()

    def _note_sweep(
        self, started_at: datetime, fate: str, matches: list[WaitMatch], left_out: set[UUID]
    ) -> None:
        """Note, pair by pair, what a sweep found and what the scheduler has read after it."""
        for pair in sorted({wait.pair for wait in self._waits.values()}):
            position = self._state.get_position(pair)
            text = "no event read"
            if position is not None:
                # A scan starts at a position, and not at a time, once that position is settled.
                is_settled = self._state.get_scan_start(pair, not_before=RUN_AFTER) == position
                text = (
                    f"read up to event {position.id} of {self._tell(position.received_at)}, "
                    f"which is {'settled' if is_settled else 'not settled'}"
                )
            found = [
                f"event {match.event_id} for wait {self._waits[match.ti_id].number}"
                f"{' (left out)' if match.ti_id in left_out else ''}"
                for match in matches
                if match.pair == pair
            ]
            self._note(
                f"pair {pair}",
                f"sweep of {self._tell(started_at)} that {fate} found {found}; {text}, "
                f"{'to' if self._state.is_read_to_end(pair) else 'not to'} the end",
            )

    def _let_time_pass_before_page(
        self, source: str, type: str, *, after: datetime | EventPosition, limit: int, **kwargs
    ):
        """Before ``find_wait_matches`` reads a page, let time pass and what is due by then happen."""
        # Taken away meanwhile: the lookups of the tasks that park in that time read pages too.
        time_left, self._scan_time_left = self._scan_time_left, None
        if time_left:
            page_time = min(self._draw_page_time((source, type), after, limit), time_left)
            self._let_time_pass(page_time)
            time_left -= page_time
        self._scan_time_left = time_left
        return _select_event_page(source, type, after=after, limit=limit, **kwargs)

    def _draw_page_time(
        self, pair: tuple[str, str], after: datetime | EventPosition, limit: int
    ) -> timedelta:
        """
        Draw how long a page of a sweep takes to arrive: little, but for one page that takes long.

        After that page the time budget of the sweep is used up. As the first page of a pair that
        is not the first of the sweep, it stops the sweep inside the events that pair has read
        before. As the last page of a pair, it is read long after the waits of the pair were loaded.
        Around an absence that pair is the slow pair.
        """
        is_first_of_pair = pair not in self._pairs_of_pages
        is_first_of_later_pair = is_first_of_pair and bool(self._pairs_of_pages)
        is_last_of_pair = not is_first_of_pair and len(self._find_events_after(pair, after)) < limit
        is_long = {
            "none": False,
            "any": len(self._pairs_of_pages) == self._long_page_number,
            "first of a later pair": is_first_of_later_pair,
            "last of a pair": is_last_of_pair,
            "first of the slow pair": is_first_of_later_pair and pair == SIM_SLOW_PAIR,
            "last of the slow pair": is_last_of_pair and pair == SIM_SLOW_PAIR,
        }[self._long_page]
        self._pairs_of_pages.append(pair)
        if is_long:
            self._long_page = "none"
            return self._long_page_time
        return self._sweep_random.draw_time(0, self._longest_page_time.total_seconds())

    def _handle_timeouts(self) -> int:
        """Do what ``SchedulerJobRunner.check_awaiting_event_timeouts`` does, and return how many it handled."""
        self._check_reading_state()
        self._is_last_look = True
        try:
            *handled, num_unresumable = expire_event_waits(session=self._session, state=self._state)
        finally:
            self._is_last_look = False
        assert not num_unresumable
        return sum(handled)

    def _handle_every_timeout(self) -> None:
        while self._handle_timeouts():
            pass


class TestNoWaitMissesAnEvent:
    # The seeds are a sample, and any others do. Every run plays the schedules that need the whole
    # overlap of a scan and of the last look at a timeout, a scan stopped inside an overlap, matches
    # that are not applied before an absence and a sweep that fails after it. With the second set of
    # bounds a run also needs the whole overlap before the park of a task, which the first set
    # needs half of. What is drawn at random around that differs from seed to seed.
    @pytest.mark.parametrize("seed", range(6))
    @pytest.mark.parametrize(
        ("clock_error", "event_commit", "wait_commit", "scan"), [(5, 20, 20, 10), (5, 50, 0, 0)]
    )
    @mock.patch("airflow.events.waits.handle_event_submit", autospec=True)
    @mock.patch("airflow.events.waits._select_event_page", autospec=True)
    @mock.patch("airflow.events.waits.EVENT_PAGES_PER_TICK", SIM_PAGES_PER_TICK)
    @mock.patch("airflow.events.waits.EVENT_PAGE_SIZE", SIM_PAGE_SIZE)
    def test_every_wait_is_resumed_with_an_event_it_can_be_resumed_with(
        self,
        select_event_page,
        submit_event,
        park_task_of_shared_run,
        session,
        sweep_clock,
        seed,
        clock_error,
        event_commit,
        wait_commit,
        scan,
    ):
        bounds = _SimBounds(
            *(timedelta(seconds=seconds) for seconds in (clock_error, event_commit, wait_commit, scan))
        )
        # The most that the module docstring allows. ``_WaitSimulation.finish`` asserts that the
        # run needed the overlap to within a second.
        assert (
            2 * bounds.clock_error + bounds.event_commit + bounds.wait_commit + bounds.scan
            == WATERMARK_OVERLAP
        )
        with time_machine.travel(SIM_START, tick=False) as traveller:
            simulation = _WaitSimulation(
                seed,
                bounds,
                session=session,
                park_task=park_task_of_shared_run,
                sweep_clock=sweep_clock,
                traveller=traveller,
                select_event_page=select_event_page,
                submit_event=submit_event,
            )
            simulation.run()
            simulation.finish()
