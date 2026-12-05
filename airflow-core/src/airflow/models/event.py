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

import enum
from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy import (
    Column,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    PrimaryKeyConstraint,
    String,
    Table,
    UniqueConstraint,
    Uuid,
    select,
)
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Mapped, mapped_column, relationship

from airflow._shared.timezones import timezone
from airflow.models.base import Base, StringID
from airflow.utils.sqlalchemy import UtcDateTime, get_dialect_name

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import Any

    from sqlalchemy import Insert
    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import ColumnElement, SQLColumnExpression

    from airflow.models.dag import DagModel
    from airflow.models.taskinstance import TaskInstance


class EventSubscriptionKind(enum.StrEnum):
    """What a Dag does with the events a subscription matches."""

    SCHEDULE = "schedule"
    WAIT = "wait"
    CANCEL = "cancel"


dag_run_event_association_table = Table(
    "dag_run_event",
    Base.metadata,
    Column(
        "dag_run_id",
        Integer,
        ForeignKey("dag_run.id", ondelete="CASCADE", name="dag_run_event_dag_run_id_fkey"),
        primary_key=True,
    ),
    Column(
        "event_id",
        Integer,
        ForeignKey("event.id", ondelete="CASCADE", name="dag_run_event_event_id_fkey"),
        primary_key=True,
    ),
    Index("idx_dag_run_event_dag_run_id", "dag_run_id"),
    Index("idx_dag_run_event_event_id", "event_id"),
)


class Event(Base):
    """
    Something that happened outside Airflow, as delivered by a producer.

    ``source`` and ``dedup_key`` together identify a delivery, so a producer resending the same
    delivery stores one row. ``keys`` holds the correlation keys that subscriptions are matched on;
    ``payload`` is never interpreted by the scheduler. ``received_at`` is set by Airflow, not by the
    producer, and is the retention filter.
    """

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(StringID(), nullable=False)
    type: Mapped[str] = mapped_column(StringID(), nullable=False)
    dedup_key: Mapped[str] = mapped_column(StringID(), nullable=False)
    keys: Mapped[dict] = mapped_column(sa.JSON(), nullable=False, default={})
    payload: Mapped[dict] = mapped_column(sa.JSON(), nullable=False, default={})
    occurred_at: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    received_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)

    __tablename__ = "event"
    __table_args__ = (
        UniqueConstraint("source", "dedup_key", name="event_source_dedup_key_uq"),
        Index("idx_event_received_at", received_at),
        Index("idx_event_source_type_received_at", source, type, received_at),
        {"sqlite_autoincrement": True},  # ensures PK values not reused
    )

    triggered_dagruns = relationship(
        "DagRun",
        secondary=dag_run_event_association_table,
        backref="triggering_events",
    )
    # The database sets ``event_wait.event_id`` to NULL when an event is deleted.
    resolved_waits: Mapped[list[EventWait]] = relationship(
        "EventWait", back_populates="event", passive_deletes=True
    )

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}(id={self.id!r}, source={self.source!r}, type={self.type!r}, "
            f"dedup_key={self.dedup_key!r}, keys={self.keys!r}, received_at={self.received_at!r})"
        )


class EventSubscriptionModel(Base):
    """
    An event subscription declared by a Dag, kept in sync by the Dag processor on every parse.

    A parse deletes the rows of subscriptions the Dag no longer declares and adds the new ones;
    the row of an unchanged subscription stays, with its ``id`` and ``created_at``.

    ``match`` keeps the JSON form of the subscription: plain strings, or the tagged
    ``{"__type": "from_run", "key": ...}`` form that only ``wait`` and ``cancel`` rows may contain.
    """

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    dag_id: Mapped[str] = mapped_column(StringID(), nullable=False)
    task_id: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    kind: Mapped[str] = mapped_column(String(10), nullable=False)
    source: Mapped[str] = mapped_column(StringID(), nullable=False)
    type: Mapped[str] = mapped_column(StringID(), nullable=False)
    match: Mapped[dict] = mapped_column(sa.JSON(), nullable=False, default={})
    conf: Mapped[dict] = mapped_column(sa.JSON(), nullable=False, default={})
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)

    dag = relationship("DagModel", back_populates="event_subscriptions")

    __tablename__ = "event_subscription"
    __table_args__ = (
        ForeignKeyConstraint(
            columns=(dag_id,),
            refcolumns=["dag.dag_id"],
            name="event_subscription_dag_id_fkey",
            ondelete="CASCADE",
        ),
        Index("idx_event_subscription_dag_id", dag_id),
        Index("idx_event_subscription_source_type", source, type),
    )

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}(dag_id={self.dag_id!r}, task_id={self.task_id!r}, "
            f"kind={self.kind!r}, source={self.source!r}, type={self.type!r}, match={self.match!r})"
        )


class EventDagRunQueue(Base):
    """An event waiting for the scheduler to create a run of a Dag that subscribed to it."""

    target_dag_id: Mapped[str] = mapped_column(StringID(), primary_key=True, nullable=False)
    event_id: Mapped[int] = mapped_column(Integer, primary_key=True, nullable=False)
    # The run conf, built at ingest from the subscription's ``conf`` mapping over the payload.
    conf: Mapped[dict | None] = mapped_column(sa.JSON(), nullable=True)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)
    event: Mapped[Event] = relationship("Event", viewonly=True)
    dag_model: Mapped[DagModel] = relationship("DagModel", viewonly=True)

    __tablename__ = "event_dag_run_queue"
    __table_args__ = (
        PrimaryKeyConstraint(target_dag_id, event_id, name="event_dag_run_queue_pkey"),
        ForeignKeyConstraint(
            (target_dag_id,),
            ["dag.dag_id"],
            name="edrq_dag_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            (event_id,),
            ["event.id"],
            name="edrq_event_fkey",
            ondelete="CASCADE",
        ),
        # The primary key cannot serve the cascade of a deleted event, which looks up by event_id alone.
        Index("idx_event_dag_run_queue_event_id", event_id),
    )

    def __eq__(self, other: object) -> bool:
        if isinstance(other, self.__class__):
            return self.target_dag_id == other.target_dag_id and self.event_id == other.event_id
        return NotImplemented

    def __hash__(self):
        return hash(self.__mapper__.primary_key)

    def __repr__(self):
        args = (f"{x.name}={getattr(self, x.name)!r}" for x in self.__mapper__.primary_key)
        return f"{self.__class__.__name__}({', '.join(args)})"


class EventWait(Base):
    """
    What a task instance parked in ``awaiting_event`` waits for, and the event that resumed it.

    One row per task instance attempt. A task that parks again in the same attempt replaces its
    row; a retried or cleared attempt has a new task instance id and so gets a row of its own,
    while the archived attempt keeps the old one. ``match`` holds plain strings only (``FromRun``
    values are resolved on the worker before the task parks).

    A wait matches the earliest event with its ``source`` and ``type`` whose keys satisfy ``match``
    and whose ``received_at`` is strictly greater than ``match_after``. A wait is resolved when
    ``resolved_at`` is set, not when ``event_id`` is: the retention sweep may delete the event of a
    resolved wait, which sets ``event_id`` back to NULL.
    """

    ti_id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, nullable=False)
    source: Mapped[str] = mapped_column(StringID(), nullable=False)
    type: Mapped[str] = mapped_column(StringID(), nullable=False)
    match: Mapped[dict] = mapped_column(sa.JSON(), nullable=False, default={})
    match_after: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)
    event_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    resolved_at: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)

    task_instance: Mapped[TaskInstance] = relationship(
        "TaskInstance", lazy="joined", back_populates="event_wait"
    )
    event: Mapped[Event | None] = relationship("Event", lazy="select", back_populates="resolved_waits")

    __tablename__ = "event_wait"
    __table_args__ = (
        ForeignKeyConstraint(
            (ti_id,),
            ["task_instance.id"],
            name="event_wait_ti_fkey",
            ondelete="CASCADE",
            onupdate="CASCADE",
        ),
        ForeignKeyConstraint(
            (event_id,),
            ["event.id"],
            name="event_wait_event_fkey",
            ondelete="SET NULL",
        ),
        # With resolved_at the range holds the unresolved waits of a source and type, which is what
        # the sweep loads; without it, every wait the pair ever had.
        Index("idx_event_wait_source_type_resolved_at", source, type, resolved_at),
        Index("idx_event_wait_event_id", event_id),
    )

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}(ti_id={self.ti_id!r}, source={self.source!r}, type={self.type!r}, "
            f"match={self.match!r}, match_after={self.match_after!r}, event_id={self.event_id!r}, "
            f"resolved_at={self.resolved_at!r})"
        )


def build_event_consumed_by_dag_clause(
    dag_id: str | SQLColumnExpression[str], event_id: int | SQLColumnExpression[int]
) -> ColumnElement[bool]:
    """Check whether the event *event_id* has started a run of the Dag *dag_id*."""
    from airflow.models.dagrun import DagRun  # Avoid circular import

    return (
        select(dag_run_event_association_table.c.event_id)
        .join(DagRun, DagRun.id == dag_run_event_association_table.c.dag_run_id)
        .where(DagRun.dag_id == dag_id, dag_run_event_association_table.c.event_id == event_id)
        .exists()
    )


def insert_event_dag_run_queue_rows(values: Sequence[dict[str, Any]], *, session: Session) -> None:
    """Insert event queue rows, ignoring (target_dag_id, event_id) pairs that are already queued."""
    stmt: Insert
    if (dialect_name := get_dialect_name(session)) == "mysql":
        # MySQL has no DO NOTHING; assigning a column to itself leaves the queued row as it is.
        stmt = mysql_insert(EventDagRunQueue).on_duplicate_key_update(created_at=EventDagRunQueue.created_at)
    elif dialect_name == "postgresql":
        stmt = pg_insert(EventDagRunQueue).on_conflict_do_nothing(
            index_elements=["target_dag_id", "event_id"]
        )
    else:
        stmt = sqlite_insert(EventDagRunQueue).on_conflict_do_nothing(
            index_elements=["target_dag_id", "event_id"]
        )
    session.execute(stmt, values)
