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

from collections.abc import Callable
from functools import partial
from typing import TYPE_CHECKING, Any, NamedTuple

import structlog
from sqlalchemy import exc, select
from sqlalchemy.orm import joinedload

from airflow._shared.observability.metrics import stats
from airflow.configuration import conf
from airflow.events.matching import extract_conf, match_keys
from airflow.events.validation import (
    validate_event_content,
    validate_event_identifier,
    validate_event_occurred_at,
)
from airflow.listeners.listener import get_listener_manager
from airflow.listeners.types import Event as ListenerEvent
from airflow.models.event import (
    Event,
    EventSubscriptionKind,
    EventSubscriptionModel,
    insert_event_dag_run_queue_rows,
)

if TYPE_CHECKING:
    from datetime import datetime

    from sqlalchemy.orm.session import Session

log = structlog.get_logger(__name__)


class EventRegistration(NamedTuple):
    """The stored event of a delivery, and whether this delivery is the one that stored it."""

    event: Event
    created: bool


class EventManager:
    """
    Store events and queue runs for the Dags that subscribe to them.

    Every ingest path goes through :meth:`register_event`, so they share one validation, dedup,
    queueing and listener behaviour. The public REST endpoint is the only ingest path so far.
    """

    def register_event(
        self,
        *,
        source: str,
        type: str,
        dedup_key: str,
        keys: dict[str, str],
        payload: dict[str, Any],
        occurred_at: datetime | None,
        session: Session,
        callback_sink: list[Callable[[], None]] | None = None,
    ) -> EventRegistration:
        """
        Store an event and queue one run for every Dag whose schedule subscription matches it.

        When an event with the same ``source`` and ``dedup_key`` is already stored, that event is
        returned with ``created=False`` and nothing is written, queued or notified. Nothing is
        committed; the caller owns the transaction.

        :param callback_sink: If specified, listener notifications are added into the list
            instead of executed inline, so a caller holding row locks can run them after
            releasing the locks.
        :raises InvalidEventError: If ``source``, ``type`` or ``dedup_key`` is not 1 to 250 printable
            ASCII characters without spaces, ``keys`` is not an object of strings, ``payload`` is not
            an object, one of the two holds something not every database stores unchanged or an
            object member whose name is a reserved serialization key (``FORBIDDEN_XCOM_KEYS``, as
            for Dag run conf and XCom values), or ``occurred_at`` is not a timezone-aware datetime
            in the range every database stores.
            Nothing is read or written in that case.
        :raises EventTooLargeError: If the compact JSON encoding of ``payload`` is over
            ``[events] max_payload_size`` bytes or that of ``keys`` over 16384 bytes. A subclass of
            ``InvalidEventError``; nothing is read or written either.
        """
        for name, value in (("source", source), ("type", type), ("dedup_key", dedup_key)):
            validate_event_identifier(name, value)
        validate_event_content(
            keys=keys, payload=payload, max_payload_size=conf.getint("events", "max_payload_size")
        )
        occurred_at = validate_event_occurred_at(occurred_at)

        existing = self._find_existing_event(source=source, dedup_key=dedup_key, session=session)
        if existing is not None:
            stats.incr("event.duplicate")
            return EventRegistration(existing, created=False)

        event = Event(
            source=source,
            type=type,
            dedup_key=dedup_key,
            keys=keys,
            payload=payload,
            occurred_at=occurred_at,
        )
        # Two writers can both miss the lookup above and race on the (source, dedup_key)
        # unique constraint. The savepoint confines the loser's failed INSERT so the caller's
        # pending rows survive the rollback.
        try:
            with session.begin_nested():
                session.add(event)
        except exc.IntegrityError:
            winner = self._find_existing_event(source=source, dedup_key=dedup_key, session=session)
            if winner is None:
                raise
            log.debug("event already stored by another writer", source=source, dedup_key=dedup_key)
            stats.incr("event.duplicate")
            return EventRegistration(winner, created=False)
        session.flush()
        stats.incr("event.received")

        self._queue_dagruns(event=event, session=session)

        listener_event = ListenerEvent(
            id=event.id,
            source=event.source,
            type=event.type,
            dedup_key=event.dedup_key,
            keys=event.keys,
            payload=event.payload,
            occurred_at=event.occurred_at,
            received_at=event.received_at,
        )
        if callback_sink is None:
            self.notify_event_received(listener_event)
        else:
            callback_sink.append(partial(self.notify_event_received, listener_event))
        return EventRegistration(event, created=True)

    @staticmethod
    def _find_existing_event(*, source: str, dedup_key: str, session: Session) -> Event | None:
        return session.scalar(select(Event).where(Event.source == source, Event.dedup_key == dedup_key))

    @staticmethod
    def _queue_dagruns(*, event: Event, session: Session) -> None:
        subscriptions = session.scalars(
            select(EventSubscriptionModel)
            .where(
                EventSubscriptionModel.kind == EventSubscriptionKind.SCHEDULE.value,
                EventSubscriptionModel.source == event.source,
                EventSubscriptionModel.type == event.type,
            )
            .options(joinedload(EventSubscriptionModel.dag))
            .order_by(EventSubscriptionModel.id)
        )
        values: list[dict[str, Any]] = []
        queued_dag_ids: set[str] = set()
        for subscription in subscriptions:
            if subscription.dag_id in queued_dag_ids or not match_keys(subscription.match, event.keys):
                continue
            dag = subscription.dag
            # No run is created while a Dag is stale, so its rows would pile up. Stale also covers a
            # Dag whose file fails to import: events that arrive meanwhile start no run of it later.
            if dag.is_paused or dag.is_draining or dag.is_stale:
                continue
            queued_dag_ids.add(subscription.dag_id)
            values.append(
                {
                    "target_dag_id": subscription.dag_id,
                    "event_id": event.id,
                    "conf": extract_conf(subscription.conf, event.payload),
                }
            )
        log.debug("event added", event_id=event.id, dags_to_queue=sorted(queued_dag_ids))
        if values:
            insert_event_dag_run_queue_rows(values, session=session)

    @staticmethod
    def notify_event_received(event: ListenerEvent) -> None:
        """Run applicable notification actions when an event is received."""
        try:
            get_listener_manager().hook.on_event_received(event=event)
        except Exception:
            log.exception("error calling listener")


event_manager = EventManager()
