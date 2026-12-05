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

from unittest import mock

import pytest
from sqlalchemy import delete, inspect, select
from sqlalchemy.orm import Session

from airflow._shared.timezones import timezone
from airflow.api_fastapi.core_api.datamodels.events import EventResponse, EventSummaryResponse
from airflow.api_fastapi.core_api.services.public.events import (
    load_event_references,
    serialize_event_summaries,
    serialize_events,
)
from airflow.models.dagrun import DagRun
from airflow.models.event import Event, EventWait
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.db import clear_db_dags, clear_db_events, clear_db_runs
from tests_common.test_utils.mock_operators import MockOperator

RECEIVED_AT = timezone.datetime(2026, 1, 2, 3, 4, 5)
SERIALIZERS = [
    pytest.param(serialize_events, EventResponse, id="with-payload"),
    pytest.param(serialize_event_summaries, EventSummaryResponse, id="without-payload"),
]


def make_event(**overrides) -> Event:
    values = {
        "source": "github",
        "type": "pull_request.labeled",
        "dedup_key": "delivery-1",
        "keys": {"repo": "apache/airflow"},
        "payload": {"pull_request": {"number": 42}},
        "occurred_at": None,
        "received_at": RECEIVED_AT,
    }
    return Event(**{**values, **overrides})


def make_event_with_runs_of(*dag_ids: str) -> Event:
    event = make_event(id=1)
    event.triggered_dagruns = [
        DagRun(
            dag_id=dag_id,
            run_id=f"{dag_id}_run",
            run_type=DagRunType.EVENT_TRIGGERED,
            triggered_by=DagRunTriggeredByType.EVENT,
            run_after=RECEIVED_AT,
            state=DagRunState.QUEUED,
        )
        for dag_id in dag_ids
    ]
    return event


@pytest.mark.parametrize(
    ("readable_dag_ids", "expected_run_dags"),
    [
        pytest.param({"dag_a"}, ["dag_a"], id="one-readable-dag"),
        pytest.param({"dag_a", "dag_b", "dag_c"}, ["dag_a", "dag_b"], id="every-dag-readable"),
        pytest.param(set(), [], id="no-readable-dag"),
        pytest.param(None, [], id="none-is-no-readable-dag"),
    ],
)
@pytest.mark.parametrize(("serialize", "response_model"), SERIALIZERS)
def test_serialize_events_narrows_the_response_and_not_the_relationship(
    serialize, response_model, readable_dag_ids, expected_run_dags
):
    event = make_event_with_runs_of("dag_a", "dag_b")
    session = mock.create_autospec(Session, instance=True)

    (response,) = serialize([event], readable_dag_ids=readable_dag_ids, session=session)

    assert type(response) is response_model
    assert response.id == event.id
    assert [run.dag_id for run in response.triggered_dagruns] == expected_run_dags
    assert [run.dag_id for run in event.triggered_dagruns] == ["dag_a", "dag_b"]
    assert response.resolved_waits == []
    session.execute.assert_not_called()


@pytest.mark.db_test
class TestResolvedWaits:
    @pytest.fixture(autouse=True)
    def clear_db(self):
        clear_db_events()
        clear_db_runs()
        clear_db_dags()
        yield
        clear_db_events()
        clear_db_runs()
        clear_db_dags()

    @staticmethod
    def add_resumed_task_instances(
        dag_maker, session, event: Event, *, dag_id: str, mapped: int = 0
    ) -> list[TaskInstance]:
        """Add a run of ``dag_id`` whose task ``wait`` (or its ``mapped`` expansions) ``event`` resumed."""
        with dag_maker(dag_id=dag_id, schedule=None, session=session, serialized=True):
            if mapped:
                MockOperator.partial(task_id="wait").expand(arg2=[str(i) for i in range(mapped)])
            else:
                EmptyOperator(task_id="wait")
        dag_run = dag_maker.create_dagrun(run_id="run", logical_date=None, run_after=RECEIVED_AT)
        for ti in dag_run.task_instances:
            ti.state = TaskInstanceState.SCHEDULED
            session.add(
                EventWait(
                    ti_id=ti.id,
                    source=event.source,
                    type=event.type,
                    match={},
                    match_after=RECEIVED_AT,
                    created_at=RECEIVED_AT,
                    event_id=event.id,
                    resolved_at=RECEIVED_AT,
                )
            )
        session.commit()
        return dag_run.task_instances

    @staticmethod
    def load_events(session) -> list[Event]:
        """Load the stored events the way the routes do, into a session that holds nothing else."""
        session.expunge_all()
        return list(session.scalars(select(Event).options(*load_event_references()).order_by(Event.id)))

    @pytest.mark.parametrize(
        ("readable_dag_ids", "expected_dags"),
        [
            pytest.param({"dag_a"}, ["dag_a"], id="one-readable-dag"),
            pytest.param({"dag_a", "dag_b", "dag_c"}, ["dag_a", "dag_b"], id="every-dag-readable"),
            pytest.param(set(), [], id="no-readable-dag"),
            pytest.param(None, [], id="none-is-no-readable-dag"),
        ],
    )
    @pytest.mark.parametrize(("serialize", "response_model"), SERIALIZERS)
    def test_narrows_the_resolved_waits_and_not_the_relationship(
        self, dag_maker, session, serialize, response_model, readable_dag_ids, expected_dags
    ):
        event = make_event()
        session.add(event)
        session.flush()
        # Stored in the reverse of the order they are returned in.
        self.add_resumed_task_instances(dag_maker, session, event, dag_id="dag_b")
        self.add_resumed_task_instances(dag_maker, session, event, dag_id="dag_a")
        (event,) = self.load_events(session)

        # The task instances are outside every dynamic region, so their map index needs no query.
        with assert_queries_count(0):
            (response,) = serialize([event], readable_dag_ids=readable_dag_ids, session=session)

        assert type(response) is response_model
        assert [reference.model_dump() for reference in response.resolved_waits] == [
            {
                "dag_id": dag_id,
                "run_id": "run",
                "task_id": "wait",
                "map_index": -1,
                "resolved_at": RECEIVED_AT,
            }
            for dag_id in expected_dags
        ]
        assert sorted(wait.task_instance.dag_id for wait in event.resolved_waits) == ["dag_a", "dag_b"]

    def test_reads_the_map_indexes_of_mapped_task_instances_in_one_query(self, dag_maker, session):
        events = [make_event(dedup_key=f"delivery-{index}") for index in range(2)]
        session.add_all(events)
        session.flush()
        self.add_resumed_task_instances(dag_maker, session, events[0], dag_id="dag_a", mapped=2)
        self.add_resumed_task_instances(dag_maker, session, events[1], dag_id="dag_b", mapped=3)
        events = self.load_events(session)

        with assert_queries_count(1):
            responses = serialize_event_summaries(
                events, readable_dag_ids={"dag_a", "dag_b"}, session=session
            )

        assert [
            [(reference.dag_id, reference.map_index) for reference in response.resolved_waits]
            for response in responses
        ] == [[("dag_a", 0), ("dag_a", 1)], [("dag_b", 0), ("dag_b", 1), ("dag_b", 2)]]

    @pytest.mark.parametrize(
        "readable_dag_ids",
        [pytest.param(None, id="none-is-no-readable-dag"), pytest.param(set(), id="no-readable-dag")],
    )
    def test_reads_no_relationship_without_a_readable_dag(self, dag_maker, session, readable_dag_ids):
        event = make_event()
        session.add(event)
        session.flush()
        self.add_resumed_task_instances(dag_maker, session, event, dag_id="dag_a")
        session.expunge_all()
        event = session.scalar(select(Event))

        with assert_queries_count(0):
            (response,) = serialize_events([event], readable_dag_ids=readable_dag_ids, session=session)

        assert (response.triggered_dagruns, response.resolved_waits) == ([], [])
        assert {"triggered_dagruns", "resolved_waits"} <= inspect(event).unloaded

    def test_leaves_out_a_wait_that_is_not_resolved(self, dag_maker, session):
        """A wait is resolved when ``resolved_at`` is set; ``event_id`` alone does not make it one."""
        event = make_event()
        session.add(event)
        session.flush()
        (task_instance,) = self.add_resumed_task_instances(dag_maker, session, event, dag_id="dag_a")
        session.get(EventWait, task_instance.id).resolved_at = None
        session.commit()
        (event,) = self.load_events(session)

        (response,) = serialize_events([event], readable_dag_ids={"dag_a"}, session=session)

        assert response.resolved_waits == []
        assert len(event.resolved_waits) == 1

    def test_leaves_out_a_task_instance_that_was_deleted_after_the_event_was_read(self, dag_maker, session):
        event = make_event()
        session.add(event)
        session.flush()
        self.add_resumed_task_instances(dag_maker, session, event, dag_id="dag_a", mapped=2)
        (event,) = self.load_events(session)
        session.execute(
            delete(TaskInstance).where(TaskInstance.dag_id == "dag_a"),
            execution_options={"synchronize_session": False},
        )

        (response,) = serialize_events([event], readable_dag_ids={"dag_a"}, session=session)

        assert response.resolved_waits == []
        assert len(event.resolved_waits) == 2
