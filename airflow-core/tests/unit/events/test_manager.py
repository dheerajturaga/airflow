#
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

import re
from datetime import datetime, timedelta, timezone as dt_timezone
from unittest import mock

import pytest
from sqlalchemy import func, insert, select
from sqlalchemy.exc import IntegrityError

from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
from airflow._shared.timezones import timezone
from airflow.events.manager import EventManager, EventRegistration, event_manager
from airflow.events.validation import MAX_EVENT_KEYS_SIZE, EventTooLargeError, InvalidEventError
from airflow.listeners import hookimpl
from airflow.listeners.types import Event as ListenerEvent
from airflow.models.dag import DagModel
from airflow.models.event import Event, EventDagRunQueue, EventSubscriptionKind, EventSubscriptionModel
from airflow.models.log import Log

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_events
from unit.listeners import event_listener

pytestmark = pytest.mark.db_test

SOURCE = "github"
TYPE = "pull_request.labeled"
DEDUP_KEY = "delivery-1"
KEYS = {"repo": "apache/airflow", "label": "preview"}
PAYLOAD = {"pull_request": {"number": 42, "head": {"sha": "abc123"}}}
FROM_RUN = {"__type": "from_run", "key": "pr_number"}


@pytest.fixture(autouse=True)
def clear_db():
    clear_db_events()
    clear_db_dags()
    yield
    clear_db_events()
    clear_db_dags()


@pytest.fixture(autouse=True)
def clear_listener_state():
    yield
    event_listener.clear()


def _add_dag(session, dag_id: str, **flags) -> DagModel:
    flags.setdefault("is_stale", False)
    dag = DagModel(dag_id=dag_id, bundle_name="testing", **flags)
    session.add(dag)
    return dag


def _add_subscription(
    session,
    dag_id: str,
    *,
    kind: str = EventSubscriptionKind.SCHEDULE.value,
    source: str = SOURCE,
    type: str = TYPE,
    match: dict | None = None,
    conf: dict | None = None,
) -> EventSubscriptionModel:
    subscription = EventSubscriptionModel(
        dag_id=dag_id,
        task_id=None,
        kind=kind,
        source=source,
        type=type,
        match=match or {},
        conf=conf or {},
    )
    session.add(subscription)
    return subscription


def _register(session, **overrides) -> EventRegistration:
    kwargs = {
        "source": SOURCE,
        "type": TYPE,
        "dedup_key": DEDUP_KEY,
        "keys": KEYS,
        "payload": PAYLOAD,
        "occurred_at": None,
        "session": session,
        **overrides,
    }
    return event_manager.register_event(**kwargs)


def _make_listener_event(**overrides) -> ListenerEvent:
    kwargs = {
        "id": 1,
        "source": SOURCE,
        "type": TYPE,
        "dedup_key": DEDUP_KEY,
        "keys": KEYS,
        "payload": PAYLOAD,
        "occurred_at": None,
        "received_at": timezone.datetime(2026, 11, 19, 12),
        **overrides,
    }
    return ListenerEvent(**kwargs)


class TestEventManager:
    @pytest.mark.parametrize(
        "occurred_at",
        [
            pytest.param(None, id="without_occurred_at"),
            pytest.param(timezone.datetime(2026, 11, 19, 11, 59), id="with_occurred_at"),
        ],
    )
    def test_register_event_stores_the_event(self, session, occurred_at):
        registration = _register(session, occurred_at=occurred_at)
        session.flush()

        stored = session.execute(select(Event)).scalar_one()
        assert registration == EventRegistration(event=stored, created=True)
        assert stored.id is not None
        assert stored.received_at is not None
        assert (stored.source, stored.type, stored.dedup_key) == (SOURCE, TYPE, DEDUP_KEY)
        assert (stored.keys, stored.payload, stored.occurred_at) == (KEYS, PAYLOAD, occurred_at)
        assert session.scalar(select(func.count()).select_from(EventDagRunQueue)) == 0

    def test_register_event_hands_on_occurred_at_in_utc(self, session, listener_manager):
        listener_manager(event_listener)

        registration = _register(
            session, occurred_at=datetime(2026, 11, 19, 6, 59, tzinfo=dt_timezone(timedelta(hours=-5)))
        )

        expected = timezone.datetime(2026, 11, 19, 11, 59)
        for occurred_at in (registration.event.occurred_at, event_listener.received[0].occurred_at):
            assert (occurred_at, occurred_at.utcoffset()) == (expected, timedelta(0))

    @pytest.mark.parametrize("field", ["source", "type", "dedup_key"])
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("git hub", id="space"),
            pytest.param("git\N{ROCKET}hub", id="outside_the_bmp"),
        ],
    )
    def test_register_event_rejects_an_invalid_identifier_before_writing_anything(
        self, session, listener_manager, field, value
    ):
        listener_manager(event_listener)

        with pytest.raises(
            InvalidEventError,
            match=f"^Event {field} must be 1 to 250 printable ASCII characters without spaces$",
        ):
            _register(session, **{field: value})

        assert not session.new
        assert session.scalar(select(func.count()).select_from(Event)) == 0
        assert event_listener.received == []

    @pytest.mark.parametrize(
        ("overrides", "error", "message"),
        [
            pytest.param(
                {"payload": {"title": "a\x00b"}},
                InvalidEventError,
                "The event payload cannot be stored: a string holds the NUL character (U+0000)",
                id="payload_not_storable",
            ),
            pytest.param(
                {"keys": {"pr_number": 42}},
                InvalidEventError,
                "The event keys must be an object whose values are strings",
                id="keys_not_strings",
            ),
            pytest.param(
                {"payload": {"object": {"__version__": 1}}},
                InvalidEventError,
                "payload.object contains reserved serialization keys: __version__. "
                "These keys are reserved for internal use.",
                id="payload_reserved_serialization_key",
            ),
            pytest.param(
                {"payload": {"blob": "x" * 54}},
                EventTooLargeError,
                "The event payload exceeds the 64 bytes allowed by [events] max_payload_size",
                id="payload_over_the_configured_size",
            ),
            pytest.param(
                {"keys": {"k": "x" * MAX_EVENT_KEYS_SIZE}},
                EventTooLargeError,
                "The event keys exceed the 16384 bytes allowed for their compact JSON encoding",
                id="keys_over_their_size",
            ),
        ],
    )
    @conf_vars({("events", "max_payload_size"): "64"})
    def test_register_event_rejects_keys_or_payload_that_cannot_be_stored_before_writing_anything(
        self, session, listener_manager, overrides, error, message
    ):
        listener_manager(event_listener)

        with pytest.raises(error, match=f"^{re.escape(message)}$"):
            _register(session, **{"payload": {"blob": "x" * 53}, **overrides})

        assert not session.new
        assert session.scalar(select(func.count()).select_from(Event)) == 0
        assert event_listener.received == []

    def test_register_event_rejects_an_occurred_at_that_cannot_be_stored_before_writing_anything(
        self, session, listener_manager
    ):
        listener_manager(event_listener)

        with pytest.raises(InvalidEventError, match="^Event occurred_at must be a timezone-aware datetime"):
            _register(session, occurred_at=timezone.datetime(2038, 1, 19, 3, 14, 8))

        assert not session.new
        assert session.scalar(select(func.count()).select_from(Event)) == 0
        assert event_listener.received == []

    @conf_vars({("events", "max_payload_size"): "64"})
    def test_register_event_stores_a_payload_of_the_configured_size(self, session):
        # The compact encoding of {"blob":"<value>"} is 11 bytes plus the value.
        registration = _register(session, payload={"blob": "x" * 53})

        assert registration.created

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_register_event_returns_the_stored_event_for_a_duplicate(self, session):
        _add_dag(session, "dag")
        _add_subscription(session, "dag")
        session.flush()
        first = _register(session, payload={"delivery": 1})

        duplicate = _register(session, payload={"delivery": 2})
        # Deduplication is scoped to the source, so the same delivery id from another source is new.
        other_source = _register(session, source="gitlab")

        assert first.created is True
        assert duplicate == EventRegistration(event=first.event, created=False)
        assert duplicate.event.payload == {"delivery": 1}
        assert other_source.created is True
        assert session.scalars(select(Event.id).order_by(Event.id)).all() == [
            first.event.id,
            other_source.event.id,
        ]
        # The repeated delivery queues nothing: the subscribed Dag still has the one row of the first.
        assert session.execute(select(EventDagRunQueue.target_dag_id, EventDagRunQueue.event_id)).all() == [
            ("dag", first.event.id)
        ]

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_register_event_returns_the_winner_when_losing_the_insert_race(self, session, listener_manager):
        """A writer that misses the lookup and loses the INSERT returns the event the winner stored.

        Rolling back the savepoint must not expunge rows the caller added before and has not flushed.
        """
        listener_manager(event_listener)
        _add_dag(session, "dag")
        _add_subscription(session, "dag")
        pending_log = Log(event="added before the savepoint")
        session.add(pending_log)
        real_lookup = EventManager._find_existing_event

        def lookup_misses_concurrent_insert(*, source, dedup_key, session):
            # Another writer stores the same delivery right after this lookup, so the INSERT
            # that follows collides with it on the (source, dedup_key) unique constraint.
            lookup.side_effect = real_lookup
            session.execute(
                insert(Event).values(
                    source=source,
                    type=TYPE,
                    dedup_key=dedup_key,
                    keys={},
                    payload={"winner": True},
                    received_at=timezone.utcnow(),
                )
            )
            return None

        with mock.patch.object(
            EventManager, "_find_existing_event", autospec=True, side_effect=lookup_misses_concurrent_insert
        ) as lookup:
            registration = _register(session)

        assert lookup.call_count == 2
        winner = session.execute(select(Event)).scalar_one()
        assert registration == EventRegistration(event=winner, created=False)
        assert winner.payload == {"winner": True}
        # The loser neither queues a run nor notifies the listener: both belong to the winner.
        assert session.scalar(select(func.count()).select_from(EventDagRunQueue)) == 0
        assert event_listener.received == []
        session.flush()
        assert (
            session.scalar(select(Log.event).where(Log.id == pending_log.id)) == "added before the savepoint"
        )

    @mock.patch.object(EventManager, "_find_existing_event", autospec=True, return_value=None)
    def test_register_event_raises_the_insert_error_that_no_stored_event_explains(self, mock_lookup, session):
        """Only a stored event with the same source and dedup key makes a failed INSERT a lost race."""
        session.add(Event(source=SOURCE, type=TYPE, dedup_key=DEDUP_KEY, keys={}, payload={}))
        session.flush()

        # Both lookups miss the row above, as if it were gone again by the time of the second one.
        with pytest.raises(IntegrityError):
            _register(session)

        assert mock_lookup.call_count == 2

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_register_event_queues_only_matching_schedulable_dags(self, session):
        for dag_id, flags in {
            "exact_match": {},
            "any_keys": {},
            "stale": {"is_stale": True},
            "paused": {"is_paused": True},
            "draining": {"is_draining": True},
            "other_keys": {},
            "from_run_in_match": {},
            "other_type": {},
            "other_source": {},
            "wait_kind": {},
            "cancel_kind": {},
        }.items():
            _add_dag(session, dag_id, **flags)
        _add_subscription(session, "exact_match", match=KEYS)
        _add_subscription(session, "any_keys", match={})
        _add_subscription(session, "stale", match={})
        _add_subscription(session, "paused", match={})
        _add_subscription(session, "draining", match={})
        _add_subscription(session, "other_keys", match={"repo": "apache/superset"})
        _add_subscription(session, "from_run_in_match", match={"pr_number": FROM_RUN})
        _add_subscription(session, "other_type", type="pull_request.closed")
        _add_subscription(session, "other_source", source="gitlab")
        _add_subscription(session, "wait_kind", kind=EventSubscriptionKind.WAIT.value)
        _add_subscription(session, "cancel_kind", kind=EventSubscriptionKind.CANCEL.value)
        session.flush()

        event = _register(session).event
        session.flush()

        rows = session.execute(select(EventDagRunQueue.target_dag_id, EventDagRunQueue.event_id)).all()
        assert sorted(rows) == [
            ("any_keys", event.id),
            ("exact_match", event.id),
        ]

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_register_event_maps_run_conf_from_the_payload(self, session):
        _add_dag(session, "with_conf")
        _add_dag(session, "without_conf")
        _add_subscription(
            session,
            "with_conf",
            conf={
                "pr_number": "pull_request.number",
                "sha": "pull_request.head.sha",
                "title": "pull_request.title",
            },
        )
        _add_subscription(session, "without_conf")
        session.flush()

        _register(session)
        session.flush()

        confs = dict(session.execute(select(EventDagRunQueue.target_dag_id, EventDagRunQueue.conf)).all())
        assert confs == {"with_conf": {"pr_number": 42, "sha": "abc123"}, "without_conf": {}}

    @pytest.mark.parametrize(
        ("keys", "expected_conf"),
        [
            pytest.param({"label": "preview"}, {"origin": "first"}, id="first_subscription_matches"),
            pytest.param({"label": "docs"}, {"origin": "second"}, id="only_second_subscription_matches"),
        ],
    )
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_register_event_queues_one_row_per_dag_from_the_first_matching_subscription(
        self, session, keys, expected_conf
    ):
        _add_dag(session, "dag")
        _add_subscription(session, "dag", match={"label": "preview"}, conf={"origin": "first_marker"})
        _add_subscription(session, "dag", match={}, conf={"origin": "second_marker"})
        session.flush()

        _register(session, keys=keys, payload={"first_marker": "first", "second_marker": "second"})
        session.flush()

        rows = session.execute(select(EventDagRunQueue.target_dag_id, EventDagRunQueue.conf)).all()
        assert rows == [("dag", expected_conf)]

    def test_register_event_notifies_the_listener_once_and_not_for_duplicates(
        self, session, listener_manager
    ):
        listener_manager(event_listener)

        event = _register(session).event
        assert _register(session).created is False

        assert [received.id for received in event_listener.received] == [event.id]

    def test_register_event_defers_notifications_to_the_callback_sink(self, session, listener_manager):
        listener_manager(event_listener)
        callback_sink: list = []

        event = _register(session, callback_sink=callback_sink).event

        assert event_listener.received == []
        assert len(callback_sink) == 1
        callback_sink[0]()
        assert [received.id for received in event_listener.received] == [event.id]

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_register_event_is_atomic_on_the_caller_session(self, session):
        _add_dag(session, "dag")
        _add_subscription(session, "dag")
        session.flush()

        event = _register(session).event
        session.flush()
        event_id = event.id
        assert session.get(Event, event_id) is not None
        assert session.scalar(select(func.count()).select_from(EventDagRunQueue)) == 1

        session.rollback()
        assert session.get(Event, event_id) is None
        assert session.scalar(select(func.count()).select_from(EventDagRunQueue)) == 0

    @mock.patch("airflow._shared.observability.metrics.stats._get_backend", autospec=True)
    def test_register_event_emits_received_and_duplicate_metrics(self, mock_get_backend, session):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        _register(session)
        mock_stats.incr.assert_any_call("event.received")
        assert mock.call("event.duplicate") not in mock_stats.incr.call_args_list

        mock_stats.incr.reset_mock()
        _register(session)
        mock_stats.incr.assert_any_call("event.duplicate")
        assert mock.call("event.received") not in mock_stats.incr.call_args_list

    def test_notify_event_received_logs_listener_errors_instead_of_raising(self, listener_manager, caplog):
        class ThrowingListener:
            @hookimpl
            def on_event_received(self, event):
                raise RuntimeError("boom")

        listener_manager(ThrowingListener())

        EventManager.notify_event_received(_make_listener_event())

        assert "error calling listener" in caplog
