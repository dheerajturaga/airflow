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

import json
from collections.abc import Generator
from datetime import datetime, timedelta
from unittest import mock
from uuid import UUID

import pytest
import time_machine
from sqlalchemy import func, inspect, select, update

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.managers.models.resource_details import (
    DagAccessEntity,
    DagDetails,
    EventDetails,
)
from airflow.api_fastapi.core_api.services.public.events import serialize_event_summaries
from airflow.events.limits import source_rate_limiter
from airflow.events.validation import MAX_EVENT_KEYS_SIZE
from airflow.models.dag import DagModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.dynamic_region import DynamicRegion
from airflow.models.event import (
    Event,
    EventDagRunQueue,
    EventSubscriptionKind,
    EventSubscriptionModel,
    EventWait,
)
from airflow.models.log import Log
from airflow.models.taskinstance import TaskInstance
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_events,
    clear_db_logs,
    clear_db_runs,
    clear_db_teams,
)
from tests_common.test_utils.format_datetime import from_datetime_to_zulu_without_ms
from tests_common.test_utils.logs import check_last_log
from tests_common.test_utils.mock_operators import MockOperator

pytestmark = pytest.mark.db_test

DEFAULT_DATE = timezone.datetime(2026, 1, 2, 3, 4, 5)
SOURCE = "github"
TYPE = "pull_request.labeled"
DAG_ID = "event_dag"
RUN_ID = "event_run"
WAIT_TASK_ID = "wait"
WAIT_TYPE = "check_suite.completed"
WAIT_MATCH = {"repo": "apache/airflow", "sha": "abc123"}
PARKED_AT = DEFAULT_DATE + timedelta(minutes=10)
RESOLVED_AT = DEFAULT_DATE + timedelta(minutes=20)
TIMEOUT_AT = DEFAULT_DATE + timedelta(hours=1)
IS_AUTHORIZED_EVENT = (
    "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.is_authorized_event"
)
IS_AUTHORIZED_DAG = (
    "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.is_authorized_dag"
)
NOT_A_JSON_NUMBER = "NaN and Infinity are not JSON numbers"
LONE_SURROGATE = "a string holds a lone surrogate, which UTF-8 cannot encode"
SERIALIZE_EVENT_SUMMARIES = "airflow.api_fastapi.core_api.routes.public.events.serialize_event_summaries"
GET_AUTHORIZED_DAG_IDS = (
    "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids"
)
EVENT_WAIT_PATH = f"/dags/{DAG_ID}/dagRuns/{RUN_ID}/taskInstances/{WAIT_TASK_ID}/-1/eventWait"
EVENT_WAITS_PATH = f"/dags/{DAG_ID}/dagRuns/{RUN_ID}/eventWaits"
ALL_EVENT_WAITS_PATH = "/dags/~/dagRuns/~/eventWaits"
LOOP_REGION_ID = UUID("018f0000-0000-7000-8000-000000000001")
LOOP_ITERATION = 2
ENDPOINTS_RETURNING_ONE_STORED_EVENT = [
    pytest.param("GET", "/events", None, id="get_events"),
    pytest.param("GET", "/events/{event_id}", None, id="get_event"),
    pytest.param(
        "POST",
        "/events",
        {"source": "github", "type": "pull_request.labeled", "dedup_key": "delivery-1"},
        id="create_event-repeated-delivery",
    ),
]


def _make_event(index: int, **overrides) -> Event:
    """Build the event of delivery ``index``: received ``index`` minutes after, occurred before, DEFAULT_DATE."""
    values = {
        "source": SOURCE,
        "type": TYPE,
        "dedup_key": f"delivery-{index}",
        "keys": {"repo": "apache/airflow", "pr_number": str(index)},
        "payload": {"pull_request": {"number": index}},
        "occurred_at": DEFAULT_DATE - timedelta(minutes=index),
        "received_at": DEFAULT_DATE + timedelta(minutes=index),
    }
    values.update(overrides)
    return Event(**values)


def _build_expected_event_summary(
    event: Event, triggered_dagruns: list[dict] | None = None, resolved_waits: list[dict] | None = None
) -> dict:
    return {
        "id": event.id,
        "source": event.source,
        "type": event.type,
        "dedup_key": event.dedup_key,
        "keys": event.keys,
        "occurred_at": from_datetime_to_zulu_without_ms(event.occurred_at),
        "received_at": from_datetime_to_zulu_without_ms(event.received_at),
        "triggered_dagruns": triggered_dagruns or [],
        "resolved_waits": resolved_waits or [],
    }


def _build_expected_event(
    event: Event, triggered_dagruns: list[dict] | None = None, resolved_waits: list[dict] | None = None
) -> dict:
    return {
        **_build_expected_event_summary(event, triggered_dagruns, resolved_waits),
        "payload": event.payload,
    }


def _build_wait_reference(dag_id: str = DAG_ID, map_index: int = -1) -> dict:
    """Build the reference to a task instance of ``add_waiting_task_instances``, as the API renders it."""
    return {
        "dag_id": dag_id,
        "run_id": RUN_ID,
        "task_id": WAIT_TASK_ID,
        "map_index": map_index,
        "resolved_at": from_datetime_to_zulu_without_ms(RESOLVED_AT),
    }


def _build_region(task_instance: TaskInstance) -> dict:
    """Build the region of a task instance in a dynamic region, as the API renders it next to its map index."""
    return {"region_id": str(task_instance.region_id), "region_index": task_instance.region_index}


def _build_expected_wait(**overrides) -> dict:
    """Build the wait of a task instance of ``add_waiting_task_instances``, as the API renders it."""
    return {
        "dag_id": DAG_ID,
        "dag_run_id": RUN_ID,
        "task_id": WAIT_TASK_ID,
        "map_index": -1,
        "waiting": True,
        "source": SOURCE,
        "type": WAIT_TYPE,
        "match": WAIT_MATCH,
        "match_after": from_datetime_to_zulu_without_ms(DEFAULT_DATE),
        "created_at": from_datetime_to_zulu_without_ms(PARKED_AT),
        "timeout_at": None,
        "resolved_at": None,
        "event_id": None,
        **overrides,
    }


class TestEvents:
    @pytest.fixture
    def time_freezer(self) -> Generator:
        freezer = time_machine.travel(DEFAULT_DATE, tick=False)
        freezer.start()

        yield

        freezer.stop()

    @pytest.fixture(autouse=True)
    def setup(self):
        clear_db_events()
        clear_db_runs()
        clear_db_dags()
        clear_db_logs()
        source_rate_limiter.reset()

        yield

        clear_db_events()
        clear_db_runs()
        clear_db_dags()
        clear_db_logs()
        source_rate_limiter.reset()

    @staticmethod
    def add_events(session, num: int = 2) -> list[Event]:
        events = [_make_event(index) for index in range(1, num + 1)]
        session.add_all(events)
        session.commit()
        return events

    @staticmethod
    def add_dag(dag_maker, session) -> None:
        with dag_maker(dag_id=DAG_ID, schedule=None, start_date=DEFAULT_DATE, session=session):
            EmptyOperator(task_id="task")

    @classmethod
    def add_event_triggered_run(cls, dag_maker, session, *events: Event) -> dict:
        """Start a run of DAG_ID from ``events`` and return its reference as the API renders it."""
        cls.add_dag(dag_maker, session)
        dag_run = dag_maker.create_dagrun(
            run_id=RUN_ID,
            run_type=DagRunType.EVENT_TRIGGERED,
            triggered_by=DagRunTriggeredByType.EVENT,
            logical_date=None,
            run_after=DEFAULT_DATE,
            state=DagRunState.QUEUED,
        )
        dag_run.triggering_events.extend(events)
        session.commit()
        return {
            "dag_id": DAG_ID,
            "run_id": RUN_ID,
            "state": "queued",
            "start_date": from_datetime_to_zulu_without_ms(dag_run.start_date),
            "end_date": None,
            "run_after": from_datetime_to_zulu_without_ms(DEFAULT_DATE),
            "logical_date": None,
        }

    @staticmethod
    def add_waiting_task_instances(
        dag_maker,
        session,
        *,
        dag_id: str = DAG_ID,
        task_id: str = WAIT_TASK_ID,
        mapped: int = 0,
        timeout_at: datetime | None = None,
        source: str = SOURCE,
        wait_type: str = WAIT_TYPE,
    ) -> list[TaskInstance]:
        """
        Park the task ``task_id`` of a new run of ``dag_id`` in ``awaiting_event``.

        With ``mapped``, the task is a mapped one and that many of its task instances are parked, in the
        order of their map index.
        """
        with dag_maker(
            dag_id=dag_id, schedule=None, start_date=DEFAULT_DATE, session=session, serialized=True
        ):
            if mapped:
                MockOperator.partial(task_id=task_id).expand(arg2=[str(i) for i in range(mapped)])
            else:
                EmptyOperator(task_id=task_id)
        dag_run = dag_maker.create_dagrun(run_id=RUN_ID, logical_date=None, run_after=DEFAULT_DATE)
        task_instances = sorted(dag_run.task_instances, key=lambda ti: ti.map_index)
        for ti in task_instances:
            ti.state = TaskInstanceState.AWAITING_EVENT
            ti.trigger_timeout = timeout_at
            session.add(
                EventWait(
                    ti_id=ti.id,
                    source=source,
                    type=wait_type,
                    match={**WAIT_MATCH, "shard": str(ti.map_index)} if mapped else WAIT_MATCH,
                    match_after=DEFAULT_DATE,
                    created_at=PARKED_AT,
                )
            )
        session.commit()
        return task_instances

    @staticmethod
    def resume_with(session, event: Event, *task_instances: TaskInstance) -> None:
        """Record that ``event`` resumed the waiting ``task_instances``, as the scheduler leaves them."""
        for ti in task_instances:
            wait = session.get(EventWait, ti.id)
            wait.event_id, wait.resolved_at = event.id, RESOLVED_AT
            ti.state = TaskInstanceState.SCHEDULED
        session.commit()

    @staticmethod
    def place_in_loop_region(session, task_instance: TaskInstance) -> dict:
        """
        Move a task instance into iteration ``LOOP_ITERATION`` of a loop; return its region as the API renders it.

        The region is not the expansion of the task itself, so the public map index of the task
        instance stays -1.
        """
        session.add(
            DynamicRegion(
                id=LOOP_REGION_ID,
                dag_id=task_instance.dag_id,
                run_id=task_instance.run_id,
                node_id="loop",
            )
        )
        session.flush()
        task_instance.region_id, task_instance.region_index = LOOP_REGION_ID, LOOP_ITERATION
        session.commit()
        return _build_region(task_instance)

    @staticmethod
    def add_event_triggered_runs_of(session, event: Event, *dag_ids: str) -> None:
        """Start one run of each of the Dags from ``event``, as when several Dags subscribe to it."""
        for dag_id in dag_ids:
            session.add(DagModel(dag_id=dag_id, bundle_name="testing"))
            dag_run = DagRun(
                dag_id=dag_id,
                run_id=f"{dag_id}_run",
                run_type=DagRunType.EVENT_TRIGGERED,
                triggered_by=DagRunTriggeredByType.EVENT,
                run_after=DEFAULT_DATE,
                state=DagRunState.QUEUED,
            )
            dag_run.triggering_events.append(event)
            session.add(dag_run)
        session.commit()


class TestEventAuthorization(TestEvents):
    @pytest.mark.parametrize(
        ("method", "path", "body"),
        [
            pytest.param("GET", "/events", None, id="get_events"),
            pytest.param("GET", "/events/1", None, id="get_event"),
            pytest.param("POST", "/events", {"source": SOURCE, "type": TYPE}, id="create_event"),
            pytest.param("GET", f"/dags/{DAG_ID}/eventSubscriptions", None, id="get_dag_event_subscriptions"),
            pytest.param("GET", EVENT_WAIT_PATH, None, id="get_task_instance_event_wait"),
            pytest.param("GET", EVENT_WAITS_PATH, None, id="get_event_waits"),
        ],
    )
    @mock.patch(IS_AUTHORIZED_EVENT, autospec=True)
    def test_authorizes_on_the_event_resource(
        self, mock_is_authorized_event, test_client, method, path, body
    ):
        mock_is_authorized_event.return_value = False

        response = test_client.request(method, path, json=body)

        assert response.status_code == 403
        mock_is_authorized_event.assert_called_once_with(
            mock.ANY, method=method, details=EventDetails(), user=mock.ANY
        )

    @mock.patch(IS_AUTHORIZED_DAG, autospec=True)
    def test_dag_event_subscriptions_require_access_to_the_dag(self, mock_is_authorized_dag, test_client):
        mock_is_authorized_dag.return_value = False

        response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions")

        assert response.status_code == 403
        mock_is_authorized_dag.assert_called_once_with(
            mock.ANY,
            method="GET",
            access_entity=None,
            details=DagDetails(id=DAG_ID, team_name=None),
            user=mock.ANY,
        )

    @pytest.mark.parametrize(
        ("path", "expected_dag_id"),
        [
            pytest.param(EVENT_WAIT_PATH, DAG_ID, id="get_task_instance_event_wait"),
            pytest.param(EVENT_WAITS_PATH, DAG_ID, id="get_event_waits"),
            pytest.param(ALL_EVENT_WAITS_PATH, None, id="get_event_waits-of-every-dag"),
        ],
    )
    @mock.patch(IS_AUTHORIZED_DAG, autospec=True)
    def test_event_waits_require_access_to_the_task_instances_of_the_dag(
        self, mock_is_authorized_dag, test_client, path, expected_dag_id
    ):
        mock_is_authorized_dag.return_value = False

        response = test_client.get(path)

        assert response.status_code == 403
        mock_is_authorized_dag.assert_called_once_with(
            mock.ANY,
            method="GET",
            access_entity=DagAccessEntity.TASK_INSTANCE,
            details=DagDetails(id=expected_dag_id, team_name=None),
            user=mock.ANY,
        )


class TestTriggeredDagRunsOfReadableDags(TestEvents):
    """An event belongs to no Dag, but the runs it started are shown only for Dags the caller may read."""

    @pytest.mark.parametrize(
        ("readable_dags", "expected_run_dags"),
        [
            pytest.param({"dag_a"}, ["dag_a"], id="one-readable-dag"),
            pytest.param({"dag_a", "dag_b"}, ["dag_a", "dag_b"], id="both-dags-readable"),
            pytest.param(set(), [], id="no-readable-dags"),
        ],
    )
    @pytest.mark.parametrize(
        ("method", "path", "body"),
        [
            pytest.param("GET", "/events", None, id="get_events"),
            pytest.param("GET", "/events/{event_id}", None, id="get_event"),
            pytest.param(
                "POST",
                "/events",
                {"source": SOURCE, "type": TYPE, "dedup_key": "delivery-1"},
                id="create_event-repeated-delivery",
            ),
        ],
    )
    @pytest.mark.usefixtures("testing_dag_bundle")
    @mock.patch(GET_AUTHORIZED_DAG_IDS, autospec=True)
    def test_returns_only_triggered_dagruns_of_readable_dags(
        self,
        mock_get_authorized_dag_ids,
        test_client,
        session,
        method,
        path,
        body,
        readable_dags,
        expected_run_dags,
    ):
        mock_get_authorized_dag_ids.return_value = readable_dags
        (event,) = self.add_events(session, num=1)
        self.add_event_triggered_runs_of(session, event, "dag_a", "dag_b")

        response = test_client.request(method, path.format(event_id=event.id), json=body)

        assert response.status_code == 200
        returned = response.json()
        (returned_event,) = returned["events"] if "events" in returned else [returned]
        assert returned_event["id"] == event.id
        assert sorted(run["dag_id"] for run in returned_event["triggered_dagruns"]) == expected_run_dags
        mock_get_authorized_dag_ids.assert_called_once_with(mock.ANY, user=mock.ANY, method="GET")


class TestResolvedWaits(TestEvents):
    """The task instances an event resumed are shown in their current attempt, for Dags the caller may read."""

    @pytest.mark.parametrize(
        ("readable_dags", "expected_dags"),
        [
            pytest.param({"dag_a"}, ["dag_a"], id="one-readable-dag"),
            pytest.param({"dag_a", "dag_b"}, ["dag_a", "dag_b"], id="both-dags-readable"),
            pytest.param(set(), [], id="no-readable-dags"),
        ],
    )
    @pytest.mark.parametrize(("method", "path", "body"), ENDPOINTS_RETURNING_ONE_STORED_EVENT)
    @mock.patch(GET_AUTHORIZED_DAG_IDS, autospec=True)
    def test_returns_only_resolved_waits_of_readable_dags(
        self,
        mock_get_authorized_dag_ids,
        test_client,
        dag_maker,
        session,
        method,
        path,
        body,
        readable_dags,
        expected_dags,
    ):
        mock_get_authorized_dag_ids.return_value = readable_dags
        (event,) = self.add_events(session, num=1)
        # Stored in the reverse of the order they are returned in.
        resumed = [
            *self.add_waiting_task_instances(dag_maker, session, dag_id="dag_b"),
            *self.add_waiting_task_instances(dag_maker, session, dag_id="dag_a"),
        ]
        self.resume_with(session, event, *resumed)

        response = test_client.request(method, path.format(event_id=event.id), json=body)

        assert response.status_code == 200
        returned = response.json()
        (returned_event,) = returned["events"] if "events" in returned else [returned]
        assert returned_event["resolved_waits"] == [_build_wait_reference(dag_id) for dag_id in expected_dags]

    @pytest.mark.parametrize(("method", "path", "body"), ENDPOINTS_RETURNING_ONE_STORED_EVENT)
    def test_locates_a_task_instance_inside_a_task_loop_by_its_region(
        self, test_client, dag_maker, session, method, path, body
    ):
        (event,) = self.add_events(session, num=1)
        (task_instance,) = self.add_waiting_task_instances(dag_maker, session)
        region = self.place_in_loop_region(session, task_instance)
        self.resume_with(session, event, task_instance)

        response = test_client.request(method, path.format(event_id=event.id), json=body)

        assert response.status_code == 200
        returned = response.json()
        (returned_event,) = returned["events"] if "events" in returned else [returned]
        assert returned_event["resolved_waits"] == [{**_build_wait_reference(), **region}]

    def test_lists_the_iterations_of_a_task_loop_in_their_order(self, test_client, dag_maker, session):
        (event,) = self.add_events(session, num=1)
        (later,) = self.add_waiting_task_instances(dag_maker, session)
        self.place_in_loop_region(session, later)
        # Stored after the later iteration and returned before it.
        earlier = TaskInstance(
            task=dag_maker.dag.get_task(WAIT_TASK_ID),
            run_id=RUN_ID,
            dag_version_id=later.dag_version_id,
            state=TaskInstanceState.AWAITING_EVENT,
            region_id=LOOP_REGION_ID,
            region_index=LOOP_ITERATION - 1,
        )
        session.add(earlier)
        session.flush()
        session.add(
            EventWait(
                ti_id=earlier.id,
                source=SOURCE,
                type=WAIT_TYPE,
                match=WAIT_MATCH,
                match_after=DEFAULT_DATE,
                created_at=PARKED_AT,
            )
        )
        session.commit()
        self.resume_with(session, event, later, earlier)

        response = test_client.get(f"/events/{event.id}")

        assert response.status_code == 200
        assert [wait["region_index"] for wait in response.json()["resolved_waits"]] == [
            LOOP_ITERATION - 1,
            LOOP_ITERATION,
        ]

    @pytest.mark.parametrize(
        ("waits_again", "expected_resolved_waits"),
        [
            pytest.param(
                True,
                [{**_build_wait_reference(), "resolved_at": from_datetime_to_zulu_without_ms(TIMEOUT_AT)}],
                id="the-next-attempt-is-resumed-by-the-same-event",
            ),
            pytest.param(False, [], id="the-next-attempt-has-not-waited"),
        ],
    )
    def test_lists_only_the_current_attempt_of_a_task_instance(
        self, test_client, dag_maker, session, waits_again, expected_resolved_waits
    ):
        (event,) = self.add_events(session, num=1)
        (first_attempt,) = self.add_waiting_task_instances(dag_maker, session)
        self.resume_with(session, event, first_attempt)
        next_attempt = first_attempt.prepare_db_for_next_try(session)
        if waits_again:
            session.add(
                EventWait(
                    ti_id=next_attempt.id,
                    source=SOURCE,
                    type=WAIT_TYPE,
                    match=WAIT_MATCH,
                    match_after=DEFAULT_DATE,
                    created_at=PARKED_AT,
                    event_id=event.id,
                    resolved_at=TIMEOUT_AT,
                )
            )
        session.commit()

        response = test_client.get(f"/events/{event.id}")

        assert response.status_code == 200
        assert response.json()["resolved_waits"] == expected_resolved_waits
        assert session.scalar(select(func.count()).select_from(EventWait)) == 1 + waits_again


class TestGetEvents(TestEvents):
    def test_should_respond_200(self, test_client, dag_maker, session):
        first, second = self.add_events(session)
        run_reference = self.add_event_triggered_run(dag_maker, session, second)
        waiting = self.add_waiting_task_instances(dag_maker, session, dag_id="waiting_dag")
        self.resume_with(session, first, *waiting)

        # The caller's readable Dags (to narrow the runs and the task instances to them), the count, the
        # events, and one query each for the runs they started and the task instances they resumed.
        with assert_queries_count(5):
            response = test_client.get("/events")

        assert response.status_code == 200
        assert response.json() == {
            "events": [
                _build_expected_event_summary(second, [run_reference]),
                _build_expected_event_summary(first, resolved_waits=[_build_wait_reference("waiting_dag")]),
            ],
            "total_entries": 2,
        }

    def test_should_not_issue_a_query_per_event_for_the_resolved_waits(self, test_client, dag_maker, session):
        first, second, _ = self.add_events(session, num=3)
        (plain,) = self.add_waiting_task_instances(dag_maker, session, dag_id="plain_dag")
        mapped = self.add_waiting_task_instances(dag_maker, session, dag_id="mapped_dag", mapped=2)
        self.resume_with(session, first, plain, mapped[1])
        self.resume_with(session, second, mapped[0])

        # One more than without mapped task instances: the map indexes of those, for all events at once.
        with assert_queries_count(6):
            response = test_client.get("/events", params={"order_by": "id"})

        assert response.status_code == 200
        assert [event["resolved_waits"] for event in response.json()["events"]] == [
            [
                {**_build_wait_reference("mapped_dag", map_index=1), **_build_region(mapped[1])},
                _build_wait_reference("plain_dag"),
            ],
            [{**_build_wait_reference("mapped_dag", map_index=0), **_build_region(mapped[0])}],
            [],
        ]

    @mock.patch(SERIALIZE_EVENT_SUMMARIES, autospec=True)
    def test_should_not_load_the_payloads(self, mock_serialize_event_summaries, test_client, session):
        self.add_events(session)
        payload_loaded = []

        def serialize(events, *, readable_dag_ids, session):
            events = list(events)
            payload_loaded.extend("payload" not in inspect(event).unloaded for event in events)
            return serialize_event_summaries(events, readable_dag_ids=readable_dag_ids, session=session)

        mock_serialize_event_summaries.side_effect = serialize

        response = test_client.get("/events")

        assert response.status_code == 200
        assert payload_loaded == [False, False]

    @pytest.mark.parametrize(
        ("params", "expected_dedup_keys"),
        [
            pytest.param({"source": SOURCE}, ["delivery-3", "delivery-1"], id="source"),
            pytest.param({"type": "job.completed"}, ["delivery-2"], id="type"),
            pytest.param({"dedup_key": "delivery-2"}, ["delivery-2"], id="dedup_key"),
            pytest.param({"source": SOURCE, "dedup_key": "delivery-2"}, [], id="source-and-dedup_key"),
            pytest.param(
                {"received_at_gte": (DEFAULT_DATE + timedelta(minutes=2)).isoformat()},
                ["delivery-3", "delivery-2"],
                id="received_at_gte",
            ),
            pytest.param(
                {"received_at_lt": (DEFAULT_DATE + timedelta(minutes=2)).isoformat()},
                ["delivery-1"],
                id="received_at_lt",
            ),
            pytest.param(
                {
                    "received_at_gt": (DEFAULT_DATE + timedelta(minutes=1)).isoformat(),
                    "received_at_lte": (DEFAULT_DATE + timedelta(minutes=2)).isoformat(),
                },
                ["delivery-2"],
                id="received_at_gt-and-lte",
            ),
        ],
    )
    def test_filters(self, test_client, session, params, expected_dedup_keys):
        session.add_all(
            [_make_event(1), _make_event(2, source="dbt_cloud", type="job.completed"), _make_event(3)]
        )
        session.commit()

        response = test_client.get("/events", params=params)

        assert response.status_code == 200
        assert [event["dedup_key"] for event in response.json()["events"]] == expected_dedup_keys
        assert response.json()["total_entries"] == len(expected_dedup_keys)

    @pytest.mark.parametrize("field", ["source", "type", "dedup_key"])
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("github\N{ROCKET}", id="character-outside-the-bmp"),
            pytest.param("github ", id="trailing-space"),
            pytest.param("git hub", id="space"),
            pytest.param("git\x00hub", id="nul"),
            pytest.param("g" * 251, id="too-long"),
            pytest.param("", id="empty"),
        ],
    )
    def test_should_respond_422_for_a_filter_value_that_no_event_can_have(
        self, test_client, session, field, value
    ):
        session.add(_make_event(1, source="github", type="github", dedup_key="github"))
        session.commit()

        # Only the caller's readable Dags are looked up. The events are not: MySQL fails on a character
        # outside the BMP and finds "github" for "github ", and PostgreSQL rejects NUL.
        with assert_queries_count(1):
            response = test_client.get("/events", params={field: value})

        assert response.status_code == 422
        [error] = response.json()["detail"]
        assert error["loc"] == ["query", field]
        assert error["type"] == "string_pattern_mismatch"

    @pytest.mark.parametrize(
        ("order_by", "expected_dedup_keys"),
        [
            pytest.param(None, ["delivery-3", "delivery-2", "delivery-1"], id="default-is-newest-first"),
            pytest.param("id", ["delivery-1", "delivery-2", "delivery-3"], id="id"),
            pytest.param("-id", ["delivery-3", "delivery-2", "delivery-1"], id="-id"),
            pytest.param("source", ["delivery-2", "delivery-1", "delivery-3"], id="source"),
            pytest.param("-type", ["delivery-1", "delivery-3", "delivery-2"], id="-type"),
            pytest.param("received_at", ["delivery-1", "delivery-2", "delivery-3"], id="received_at"),
            pytest.param("occurred_at", ["delivery-3", "delivery-2", "delivery-1"], id="occurred_at"),
            pytest.param("-dedup_key", ["delivery-3", "delivery-2", "delivery-1"], id="-dedup_key"),
        ],
    )
    def test_order_by(self, test_client, session, order_by, expected_dedup_keys):
        session.add_all(
            [
                _make_event(1),
                _make_event(2, source="dbt_cloud", type="job.completed"),
                _make_event(3, source="slack", type="message.posted"),
            ]
        )
        session.commit()

        response = test_client.get("/events", params={"order_by": order_by} if order_by else None)

        assert response.status_code == 200
        assert [event["dedup_key"] for event in response.json()["events"]] == expected_dedup_keys

    def test_order_by_raises_400_for_invalid_attr(self, test_client):
        response = test_client.get("/events", params={"order_by": "fake"})

        assert response.status_code == 400
        assert response.json()["detail"] == (
            "Ordering with 'fake' is disallowed or the attribute does not exist on the model"
        )

    @pytest.mark.parametrize(
        ("params", "expected_dedup_keys"),
        [
            pytest.param({"limit": 2}, ["delivery-5", "delivery-4"], id="limit"),
            pytest.param({"offset": 3}, ["delivery-2", "delivery-1"], id="offset"),
            pytest.param({"limit": 2, "offset": 1}, ["delivery-4", "delivery-3"], id="limit-and-offset"),
        ],
    )
    def test_limit_and_offset(self, test_client, session, params, expected_dedup_keys):
        self.add_events(session, num=5)

        response = test_client.get("/events", params=params)

        assert response.status_code == 200
        assert [event["dedup_key"] for event in response.json()["events"]] == expected_dedup_keys
        assert response.json()["total_entries"] == 5

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/events")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/events")
        assert response.status_code == 403


class TestGetEvent(TestEvents):
    def test_should_respond_200(self, test_client, dag_maker, session):
        (event,) = self.add_events(session, num=1)
        run_reference = self.add_event_triggered_run(dag_maker, session, event)
        waiting = self.add_waiting_task_instances(dag_maker, session, dag_id="waiting_dag")
        self.resume_with(session, event, *waiting)

        # The caller's readable Dags (to narrow the runs and the task instances to them), the event, the
        # runs it started and the task instances it resumed.
        with assert_queries_count(4):
            response = test_client.get(f"/events/{event.id}")

        assert response.status_code == 200
        assert response.json() == _build_expected_event(
            event, [run_reference], [_build_wait_reference("waiting_dag")]
        )

    @pytest.mark.enable_redact
    def test_should_mask_sensitive_payload(self, test_client, session):
        session.add(_make_event(1, payload={"password": "hunter2", "pull_request": {"number": 1}}))
        session.commit()
        event_id = session.scalar(select(Event.id))

        response = test_client.get(f"/events/{event_id}")

        assert response.status_code == 200
        assert response.json()["payload"] == {"password": "***", "pull_request": {"number": 1}}

    def test_should_respond_404(self, test_client):
        response = test_client.get("/events/1")

        assert response.status_code == 404
        assert response.json()["detail"] == "The Event with ID: `1` was not found"

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/events/1")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/events/1")
        assert response.status_code == 403


class TestCreateEvent(TestEvents):
    body = {
        "source": SOURCE,
        "type": TYPE,
        "dedup_key": "delivery-1",
        "keys": {"repo": "apache/airflow", "pr_number": "42"},
        "payload": {"pull_request": {"number": 42, "head": {"sha": "abc123"}}},
        "occurred_at": "2026-01-02T03:00:00Z",
    }

    @pytest.mark.usefixtures("time_freezer")
    def test_should_respond_201(self, test_client, session):
        response = test_client.post("/events", json=self.body)

        assert response.status_code == 201
        event = session.scalar(select(Event))
        assert response.json() == {
            "id": event.id,
            "source": SOURCE,
            "type": TYPE,
            "dedup_key": "delivery-1",
            "keys": {"repo": "apache/airflow", "pr_number": "42"},
            "payload": {"pull_request": {"number": 42, "head": {"sha": "abc123"}}},
            "occurred_at": "2026-01-02T03:00:00Z",
            "received_at": from_datetime_to_zulu_without_ms(DEFAULT_DATE),
            "triggered_dagruns": [],
            "resolved_waits": [],
        }
        assert (event.keys, event.payload) == (self.body["keys"], self.body["payload"])
        check_last_log(session, dag_id=None, event="create_event", logical_date=None)

    def test_should_generate_a_dedup_key_when_omitted(self, test_client, session):
        body = {"source": SOURCE, "type": TYPE}

        first = test_client.post("/events", json=body)
        second = test_client.post("/events", json=body)

        assert (first.status_code, second.status_code) == (201, 201)
        dedup_keys = {first.json()["dedup_key"], second.json()["dedup_key"]}
        assert len(dedup_keys) == 2
        assert all(len(dedup_key) == 32 and int(dedup_key, 16) >= 0 for dedup_key in dedup_keys)
        assert session.scalar(select(func.count()).select_from(Event)) == 2

    def test_should_respond_200_with_the_stored_event_for_a_repeated_delivery(
        self, test_client, dag_maker, session
    ):
        # Without a Dag the caller may read, what the event did in a Dag is not looked up at all.
        self.add_dag(dag_maker, session)
        first = test_client.post("/events", json=self.body)
        # The lookup that finds the duplicate also returns it, so the event is not selected again:
        # that lookup, the caller's readable Dags, the runs the event started, the task instances it
        # resumed and the audit log entry.
        with assert_queries_count(5):
            second = test_client.post("/events", json={**self.body, "payload": {"changed": True}})

        assert (first.status_code, second.status_code) == (201, 200)
        assert second.json() == first.json()
        assert session.scalar(select(func.count()).select_from(Event)) == 1

    def test_should_keep_the_payload_out_of_the_audit_log(self, test_client, session):
        """A payload within the default limit is larger than the audit log's ``extra`` column on MySQL."""
        payload = {"blob": "x" * 100_000}

        response = test_client.post("/events", json={**self.body, "payload": payload})

        assert response.status_code == 201
        assert session.scalar(select(Event.payload)) == payload
        assert json.loads(session.scalar(select(Log.extra).where(Log.event == "create_event"))) == {
            "source": SOURCE,
            "type": TYPE,
            "dedup_key": "delivery-1",
            "keys": {"repo": "apache/airflow", "pr_number": "42"},
            "payload": "***",
            "occurred_at": "2026-01-02T03:00:00Z",
            "method": "POST",
        }

    @mock.patch(GET_AUTHORIZED_DAG_IDS, autospec=True)
    def test_should_not_resolve_the_readable_dags_for_a_new_event(
        self, mock_get_authorized_dag_ids, test_client
    ):
        """A new event has started no run, so storing it never pays for listing the caller's Dags."""
        response = test_client.post("/events", json=self.body)

        assert response.status_code == 201
        assert response.json()["triggered_dagruns"] == []
        mock_get_authorized_dag_ids.assert_not_called()

    def test_should_not_look_up_what_a_new_event_did(self, test_client):
        """A new event has started no run and resumed no task, so storing it reads neither."""
        # The lookup of an earlier delivery, the insert in its savepoint (3 statements), the
        # subscriptions the event matches and the audit log entry.
        with assert_queries_count(6):
            response = test_client.post("/events", json=self.body)

        assert response.status_code == 201
        assert (response.json()["triggered_dagruns"], response.json()["resolved_waits"]) == ([], [])

    def test_should_queue_a_run_for_a_subscribed_dag(self, test_client, dag_maker, session):
        self.add_dag(dag_maker, session)
        session.add(
            EventSubscriptionModel(
                dag_id=DAG_ID,
                task_id=None,
                kind=EventSubscriptionKind.SCHEDULE.value,
                source=SOURCE,
                type=TYPE,
                match={"repo": "apache/airflow"},
                conf={"pr_number": "pull_request.number", "sha": "pull_request.head.sha"},
            )
        )
        session.commit()

        response = test_client.post("/events", json=self.body)

        assert response.status_code == 201
        queued = session.scalars(select(EventDagRunQueue)).all()
        assert [(row.target_dag_id, row.event_id, row.conf) for row in queued] == [
            (DAG_ID, response.json()["id"], {"pr_number": 42, "sha": "abc123"})
        ]

    @pytest.mark.parametrize(
        ("payload", "expected_status_code"),
        [
            # The compact encoding of {"blob":"<value>"} is 11 bytes plus the value.
            pytest.param({"blob": "x" * 53}, 201, id="at-the-limit"),
            pytest.param({"blob": "x" * 54}, 413, id="one-byte-over"),
            # A rocket is 4 bytes in UTF-8, the encoding that is measured: neither the 1 character
            # it is, nor the 12 bytes of its ASCII escape in the request body.
            pytest.param({"blob": "\N{ROCKET}" * 13}, 201, id="multi-byte-characters-within"),
            pytest.param({"blob": "\N{ROCKET}" * 14}, 413, id="multi-byte-characters-over"),
        ],
    )
    @conf_vars({("events", "max_payload_size"): "64"})
    def test_should_bound_the_compact_encoding_of_the_payload(
        self, test_client, session, payload, expected_status_code
    ):
        # Every other field, and the whitespace of this request body, is outside the limit.
        body = json.dumps({**self.body, "keys": {"padding": "k" * 200}, "payload": payload}, indent=4)
        assert len(body) > 64

        response = test_client.post("/events", content=body, headers={"content-type": "application/json"})

        assert response.status_code == expected_status_code
        if expected_status_code == 413:
            assert response.json()["detail"] == (
                "The event payload exceeds the 64 bytes allowed by [events] max_payload_size"
            )
        stored_events = 1 if expected_status_code == 201 else 0
        assert session.scalar(select(func.count()).select_from(Event)) == stored_events

    @pytest.mark.parametrize(
        ("keys", "expected_status_code", "logged_keys"),
        [
            # The compact encoding of {"k":"<value>"} is 8 bytes plus the value.
            pytest.param(
                {"k": "x" * (MAX_EVENT_KEYS_SIZE - 8)},
                201,
                {"k": "x" * (MAX_EVENT_KEYS_SIZE - 8)},
                id="at-the-limit",
            ),
            pytest.param({"k": "x" * (MAX_EVENT_KEYS_SIZE - 7)}, 413, "***", id="one-byte-over"),
        ],
    )
    def test_should_bound_the_compact_encoding_of_the_keys(
        self, test_client, session, keys, expected_status_code, logged_keys
    ):
        response = test_client.post("/events", json={**self.body, "keys": keys})

        assert response.status_code == expected_status_code
        if expected_status_code == 413:
            assert response.json()["detail"] == (
                "The event keys exceed the 16384 bytes allowed for their compact JSON encoding"
            )
        stored_events = 1 if expected_status_code == 201 else 0
        assert session.scalar(select(func.count()).select_from(Event)) == stored_events
        # The request is logged before it is checked: keys that are refused are not copied there.
        logged = json.loads(session.scalar(select(Log.extra).where(Log.event == "create_event")))
        assert logged["keys"] == logged_keys

    @conf_vars({("events", "max_events_per_minute_per_source"): "1"})
    @mock.patch("airflow.events.limits.time", autospec=True)
    def test_should_respond_429_when_a_source_exceeds_its_rate_limit(self, mock_time, test_client, session):
        # Stop the clock of the rate limiter, and only that clock: Retry-After counts down with the
        # time that passes between the first two requests.
        mock_time.monotonic.return_value = 1_000.0
        source_rate_limiter.reset()

        first = test_client.post("/events", json=self.body)
        second = test_client.post("/events", json={**self.body, "dedup_key": "delivery-2"})
        other_source = test_client.post("/events", json={**self.body, "source": "dbt_cloud"})

        assert first.status_code == 201
        assert second.status_code == 429
        assert second.headers["Retry-After"] == "60"
        assert second.json()["detail"] == (
            "Source `github` has sent more events this minute than this API server accepts"
        )
        assert other_source.status_code == 201
        assert session.scalars(select(Event.dedup_key).order_by(Event.id)).all() == [
            "delivery-1",
            "delivery-1",
        ]

    @conf_vars({("events", "max_events_per_minute_per_source"): "1"})
    def test_should_count_a_rejected_event_against_the_rate_limit_of_its_source(self, test_client, session):
        source_rate_limiter.reset()

        rejected = test_client.post("/events", json={**self.body, "payload": {"title": "a\x00b"}})
        limited = test_client.post("/events", json=self.body)

        assert (rejected.status_code, limited.status_code) == (422, 429)
        assert session.scalar(select(func.count()).select_from(Event)) == 0

    @pytest.mark.parametrize(
        "body",
        [
            pytest.param({**body, "fake": {}}, id="unknown-attribute"),
            pytest.param({"type": TYPE}, id="missing-source"),
            pytest.param({**body, "type": ""}, id="empty-type"),
            pytest.param({**body, "source": "s" * 251}, id="source-too-long"),
            pytest.param({**body, "dedup_key": ""}, id="empty-dedup_key"),
            pytest.param({**body, "keys": {"pr_number": 42}}, id="non-string-key-value"),
            pytest.param({**body, "payload": ["not", "an", "object"]}, id="payload-not-an-object"),
            pytest.param({**body, "occurred_at": "2026-01-02T03:00:00"}, id="naive-occurred_at"),
            pytest.param(
                {**body, "occurred_at": "9999-12-31T23:59:59-12:00"}, id="occurred_at-overflows-in-utc"
            ),
            pytest.param({**body, "occurred_at": "2038-01-19T03:14:08Z"}, id="occurred_at-after-2038"),
        ],
    )
    def test_should_respond_422_for_an_invalid_body(self, test_client, session, body):
        response = test_client.post("/events", json=body)

        assert response.status_code == 422
        assert session.scalar(select(func.count()).select_from(Event)) == 0

    @pytest.mark.parametrize("field", ["source", "type", "dedup_key"])
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("git\N{ROCKET}hub", id="character-outside-the-bmp"),
            pytest.param("git\N{HIRAGANA LETTER A}hub", id="character-inside-the-bmp"),
            pytest.param("git hub", id="space"),
            pytest.param("github ", id="trailing-space"),
            pytest.param("github\n", id="trailing-newline"),
            pytest.param("git\x00hub", id="nul"),
        ],
    )
    def test_should_respond_422_for_an_identifier_that_is_not_printable_ascii(
        self, test_client, session, field, value
    ):
        response = test_client.post("/events", json={**self.body, field: value})

        assert response.status_code == 422
        assert [(error["loc"], error["type"]) for error in response.json()["detail"]] == [
            (["body", field], "string_pattern_mismatch")
        ]
        assert session.scalar(select(func.count()).select_from(Event)) == 0

    def test_should_store_identifiers_made_of_every_printable_ascii_character(self, test_client, session):
        identifier = "".join(chr(code_point) for code_point in range(0x21, 0x7F))
        body = {**self.body, "source": identifier, "type": identifier, "dedup_key": identifier}

        first = test_client.post("/events", json=body)
        repeated = test_client.post("/events", json=body)
        listed = test_client.get(
            "/events", params={"source": identifier, "type": identifier, "dedup_key": identifier}
        )

        assert (first.status_code, repeated.status_code, listed.status_code) == (201, 200, 200)
        event = first.json()
        assert (event["source"], event["type"], event["dedup_key"]) == (identifier, identifier, identifier)
        assert repeated.json() == event
        del event["payload"]
        assert listed.json() == {"events": [event], "total_entries": 1}

    @pytest.mark.parametrize(
        ("field", "value_as_json", "reason"),
        [
            pytest.param("payload", '{"score": NaN}', NOT_A_JSON_NUMBER, id="payload-nan"),
            pytest.param("payload", '{"score": Infinity}', NOT_A_JSON_NUMBER, id="payload-infinity"),
            pytest.param(
                "payload",
                '{"runs": [1, {"score": -Infinity}]}',
                NOT_A_JSON_NUMBER,
                id="payload-nested-negative-infinity",
            ),
            pytest.param("payload", '{"score": 1e999}', NOT_A_JSON_NUMBER, id="payload-float-overflow"),
            pytest.param("payload", r'{"title": "\ud800"}', LONE_SURROGATE, id="payload-lone-surrogate"),
            pytest.param(
                "payload", r'{"\udfff": "title"}', LONE_SURROGATE, id="payload-lone-surrogate-in-a-name"
            ),
            pytest.param("keys", r'{"repo": "\ud800"}', LONE_SURROGATE, id="keys-lone-surrogate"),
            pytest.param(
                "keys", r'{"\udfff": "apache/airflow"}', LONE_SURROGATE, id="keys-lone-surrogate-in-a-name"
            ),
            # PostgreSQL does not store it in the conf of a run.
            pytest.param(
                "payload",
                r'{"title": "a\u0000b"}',
                "a string holds the NUL character (U+0000)",
                id="payload-nul",
            ),
            # MySQL does not store these, or not unchanged, so no database is asked to.
            pytest.param(
                "payload",
                '{"a":' * 101 + "1" + "}" * 101,
                "it is nested deeper than 100 levels",
                id="payload-nested-101-levels",
            ),
            pytest.param(
                "payload",
                '{"n": ' + "9" * 400 + "}",
                "an integer is outside the 64-bit range (-2**63 to 2**64 - 1)",
                id="payload-400-digit-integer",
            ),
            pytest.param(
                "payload",
                '{"n": 18446744073709551616}',
                "an integer is outside the 64-bit range (-2**63 to 2**64 - 1)",
                id="payload-integer-above-64-bits",
            ),
            pytest.param(
                "payload",
                '{"' + "k" * 65536 + '": 1}',
                "an object name is longer than 65535 bytes",
                id="payload-name-too-long",
            ),
        ],
    )
    def test_should_respond_422_when_payload_or_keys_cannot_be_stored_on_every_database(
        self, test_client, session, field, value_as_json, reason
    ):
        # The body is written as text: a JSON parser reads these values, but the encoder of the test
        # client refuses to write some of them.
        body = json.dumps({**self.body, field: "<value>"}).replace('"<value>"', value_as_json)

        response = test_client.post("/events", content=body, headers={"content-type": "application/json"})

        assert response.status_code == 422
        assert response.json()["detail"] == f"The event {field} cannot be stored: {reason}"
        assert session.scalar(select(func.count()).select_from(Event)) == 0

    @pytest.mark.parametrize(
        ("field", "value", "place"),
        [
            pytest.param(
                "payload",
                {"checks": [{"output": {"__data__": "abc"}}]},
                "payload.checks[0].output contains reserved serialization keys: __data__",
                id="payload",
            ),
            pytest.param(
                "keys",
                {"__type": "dict", "__source": "x"},
                "keys contains reserved serialization keys: __source, __type",
                id="keys",
            ),
        ],
    )
    def test_should_respond_422_when_payload_or_keys_hold_a_reserved_serialization_key(
        self, test_client, session, field, value, place
    ):
        response = test_client.post("/events", json={**self.body, field: value})

        assert response.status_code == 422
        assert response.json()["detail"] == f"{place}. These keys are reserved for internal use."
        assert session.scalar(select(func.count()).select_from(Event)) == 0

    def test_should_store_a_payload_at_the_limits_of_every_database(self, test_client, session):
        payload = json.loads('{"a":' * 99 + '{"lowest": -9223372036854775808}' + "}" * 99)
        payload["highest"] = 18446744073709551615
        payload["k" * 65535] = 1

        response = test_client.post("/events", json={**self.body, "payload": payload})

        assert response.status_code == 201
        session.expire_all()
        assert session.scalar(select(Event.payload)) == payload

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post("/events", json=self.body)
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client, session):
        response = unauthorized_test_client.post("/events", json=self.body)

        assert response.status_code == 403
        assert session.scalar(select(func.count()).select_from(Event)) == 0


class TestGetDagEventSubscriptions(TestEvents):
    def add_subscriptions(self, dag_maker, session) -> list[EventSubscriptionModel]:
        self.add_dag(dag_maker, session)
        subscriptions = [
            EventSubscriptionModel(
                dag_id=DAG_ID,
                task_id=None,
                kind=EventSubscriptionKind.SCHEDULE.value,
                source=SOURCE,
                type=TYPE,
                match={"repo": "apache/airflow", "label": "preview"},
                conf={"pr_number": "pull_request.number"},
                created_at=DEFAULT_DATE,
            ),
            EventSubscriptionModel(
                dag_id=DAG_ID,
                task_id="wait_for_checks",
                kind=EventSubscriptionKind.WAIT.value,
                source=SOURCE,
                type=WAIT_TYPE,
                match={"repo": "apache/airflow", "pr_number": {"__type": "from_run", "key": "pr_number"}},
                conf={},
                created_at=DEFAULT_DATE,
            ),
        ]
        session.add_all(subscriptions)
        session.commit()
        return subscriptions

    @staticmethod
    def build_expected_subscription(subscription: EventSubscriptionModel) -> dict:
        return {
            "id": subscription.id,
            "dag_id": DAG_ID,
            "task_id": subscription.task_id,
            "kind": subscription.kind,
            "source": subscription.source,
            "type": subscription.type,
            "match": subscription.match,
            "conf": subscription.conf,
            "created_at": from_datetime_to_zulu_without_ms(DEFAULT_DATE),
        }

    def test_should_respond_200(self, test_client, dag_maker, session):
        schedule, wait = self.add_subscriptions(dag_maker, session)

        with assert_queries_count(4):
            response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions")

        assert response.status_code == 200
        assert response.json() == {
            "event_subscriptions": [
                self.build_expected_subscription(schedule),
                self.build_expected_subscription(wait),
            ],
            "total_entries": 2,
        }

    def test_limit_and_offset(self, test_client, dag_maker, session):
        _, wait = self.add_subscriptions(dag_maker, session)

        response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions", params={"limit": 1, "offset": 1})

        assert response.status_code == 200
        assert response.json() == {
            "event_subscriptions": [self.build_expected_subscription(wait)],
            "total_entries": 2,
        }

    @pytest.mark.parametrize(
        ("kind", "expected_task_ids"),
        [
            pytest.param("schedule", [None], id="schedule"),
            pytest.param("wait", ["wait_for_checks"], id="wait"),
            pytest.param("cancel", [], id="cancel"),
        ],
    )
    def test_kind_filters_before_the_page_is_cut(
        self, test_client, dag_maker, session, kind, expected_task_ids
    ):
        self.add_subscriptions(dag_maker, session)

        response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions", params={"kind": kind, "limit": 1})

        assert response.status_code == 200
        body = response.json()
        assert [subscription["task_id"] for subscription in body["event_subscriptions"]] == expected_task_ids
        assert body["total_entries"] == len(expected_task_ids)

    def test_should_respond_422_for_an_unknown_kind(self, test_client, dag_maker, session):
        self.add_dag(dag_maker, session)

        response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions", params={"kind": "other"})

        assert response.status_code == 422

    def test_should_respond_200_empty_for_a_dag_without_subscriptions(self, test_client, dag_maker, session):
        self.add_dag(dag_maker, session)

        response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions")

        assert response.status_code == 200
        assert response.json() == {"event_subscriptions": [], "total_entries": 0}

    def test_should_respond_404_for_an_unknown_dag(self, test_client):
        response = test_client.get("/dags/missing/eventSubscriptions")

        assert response.status_code == 404
        assert response.json()["detail"] == "The Dag with ID: `missing` was not found"

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/dags/{DAG_ID}/eventSubscriptions")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/dags/{DAG_ID}/eventSubscriptions")
        assert response.status_code == 403


class TestGetTaskInstanceEventWait(TestEvents):
    @pytest.mark.parametrize(
        ("timeout_at", "expected_timeout_at"),
        [
            pytest.param(TIMEOUT_AT, from_datetime_to_zulu_without_ms(TIMEOUT_AT), id="with-timeout"),
            pytest.param(None, None, id="without-timeout"),
        ],
    )
    def test_should_respond_200_for_a_waiting_task_instance(
        self, test_client, dag_maker, session, timeout_at, expected_timeout_at
    ):
        self.add_waiting_task_instances(dag_maker, session, timeout_at=timeout_at)

        # The team of the Dag (for the permission check), whether the task has task instances in a
        # dynamic region, and the task instance with its wait.
        with assert_queries_count(3):
            response = test_client.get(EVENT_WAIT_PATH)

        assert response.status_code == 200
        assert response.json() == _build_expected_wait(timeout_at=expected_timeout_at)

    def test_should_respond_200_with_the_event_for_a_resumed_task_instance(
        self, test_client, dag_maker, session
    ):
        (event,) = self.add_events(session, num=1)
        (task_instance,) = self.add_waiting_task_instances(dag_maker, session, timeout_at=TIMEOUT_AT)
        self.resume_with(session, event, task_instance)

        response = test_client.get(EVENT_WAIT_PATH)

        assert response.status_code == 200
        # The deadline of a wait that is over is not reported, although the task instance still has it.
        assert response.json() == _build_expected_wait(
            waiting=False, resolved_at=from_datetime_to_zulu_without_ms(RESOLVED_AT), event_id=event.id
        )
        assert session.scalar(select(TaskInstance.trigger_timeout)) == TIMEOUT_AT

    @pytest.mark.parametrize("map_index", [0, 1])
    def test_should_respond_200_for_a_mapped_task_instance(self, test_client, dag_maker, session, map_index):
        task_instances = self.add_waiting_task_instances(dag_maker, session, mapped=2)

        response = test_client.get(
            f"/dags/{DAG_ID}/dagRuns/{RUN_ID}/taskInstances/{WAIT_TASK_ID}/{map_index}/eventWait"
        )

        assert response.status_code == 200
        assert response.json() == _build_expected_wait(
            map_index=map_index,
            match={**WAIT_MATCH, "shard": str(map_index)},
            **_build_region(task_instances[map_index]),
        )

    def test_should_respond_200_with_the_region_of_a_task_instance_inside_a_task_loop(
        self, test_client, dag_maker, session
    ):
        (task_instance,) = self.add_waiting_task_instances(dag_maker, session)
        region = self.place_in_loop_region(session, task_instance)

        response = test_client.get(EVENT_WAIT_PATH, params=region)

        assert response.status_code == 200
        assert response.json() == _build_expected_wait(**region)

    @pytest.mark.parametrize(
        ("dag_id", "run_id", "task_id", "map_index"),
        [
            pytest.param("missing", RUN_ID, WAIT_TASK_ID, -1, id="unknown-dag"),
            pytest.param(DAG_ID, "missing", WAIT_TASK_ID, -1, id="unknown-run"),
            pytest.param(DAG_ID, RUN_ID, "missing", -1, id="unknown-task"),
            pytest.param(DAG_ID, RUN_ID, WAIT_TASK_ID, 0, id="unknown-map-index"),
        ],
    )
    def test_should_respond_404_for_an_unknown_task_instance(
        self, test_client, dag_maker, session, dag_id, run_id, task_id, map_index
    ):
        self.add_waiting_task_instances(dag_maker, session)

        response = test_client.get(
            f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/{map_index}/eventWait"
        )

        assert response.status_code == 404
        assert response.json()["detail"] == (
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` "
            f"and map_index: `{map_index}` was not found"
        )

    def test_should_respond_404_for_a_task_instance_that_has_not_waited(
        self, test_client, dag_maker, session
    ):
        self.add_dag(dag_maker, session)
        dag_maker.create_dagrun(run_id=RUN_ID, logical_date=None, run_after=DEFAULT_DATE)
        session.commit()

        response = test_client.get(f"/dags/{DAG_ID}/dagRuns/{RUN_ID}/taskInstances/task/-1/eventWait")

        assert response.status_code == 404
        assert response.json()["detail"] == (
            f"The Task Instance with dag_id: `{DAG_ID}`, run_id: `{RUN_ID}`, task_id: `task` "
            "and map_index: `-1` has not waited for an event"
        )

    def test_should_respond_404_when_only_an_earlier_attempt_waited(self, test_client, dag_maker, session):
        (first_attempt,) = self.add_waiting_task_instances(dag_maker, session)
        first_attempt.prepare_db_for_next_try(session)
        session.commit()

        response = test_client.get(EVENT_WAIT_PATH)

        assert response.status_code == 404
        assert response.json()["detail"].endswith("has not waited for an event")
        assert session.scalar(select(EventWait.ti_id)) == first_attempt.id

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(EVENT_WAIT_PATH)
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(EVENT_WAIT_PATH)
        assert response.status_code == 403


class TestGetEventWaits(TestEvents):
    """The waits of the current attempt of task instances, listed across task instances, runs and Dags."""

    def add_waits_of_four_dags(self, dag_maker, session) -> None:
        """
        Add five waits, told apart below by the Dag and the map index of their task instance.

        ``dag_a``: two task instances of a mapped task, still waiting. ``dag_b``: another task, source
        and type, resumed by an event. ``dag_c``: a wait that ended without an event. ``dag_d``: a task
        instance inside a task loop, still waiting.
        """
        (event,) = self.add_events(session, num=1)
        self.add_waiting_task_instances(dag_maker, session, dag_id="dag_a", mapped=2)
        (resumed,) = self.add_waiting_task_instances(
            dag_maker,
            session,
            dag_id="dag_b",
            task_id="other_wait",
            source="dbt_cloud",
            wait_type="job.completed",
        )
        self.resume_with(session, event, resumed)
        (ended,) = self.add_waiting_task_instances(dag_maker, session, dag_id="dag_c")
        # NULL, the state a comparison with `awaiting_event` alone does not match.
        ended.state = None
        (in_loop,) = self.add_waiting_task_instances(dag_maker, session, dag_id="dag_d")
        self.place_in_loop_region(session, in_loop)

    @staticmethod
    def get_dags_and_map_indexes(response) -> list[tuple[str, int]]:
        return [(wait["dag_id"], wait["map_index"]) for wait in response.json()["event_waits"]]

    @pytest.mark.parametrize(
        ("path", "params"),
        [
            pytest.param(
                EVENT_WAITS_PATH, {"task_id": "task", "map_index": -1}, id="task-instance-that-has-not-waited"
            ),
            pytest.param(EVENT_WAITS_PATH, {"task_id": "missing", "map_index": -1}, id="unknown-task"),
            pytest.param(f"/dags/{DAG_ID}/dagRuns/missing/eventWaits", {}, id="unknown-run"),
            pytest.param(f"/dags/missing/dagRuns/{RUN_ID}/eventWaits", {}, id="unknown-dag"),
        ],
    )
    def test_should_respond_200_empty_without_a_wait(self, test_client, dag_maker, session, path, params):
        self.add_dag(dag_maker, session)
        dag_maker.create_dagrun(run_id=RUN_ID, logical_date=None, run_after=DEFAULT_DATE)
        session.commit()

        response = test_client.get(path, params=params)

        assert response.status_code == 200
        assert response.json() == {"event_waits": [], "total_entries": 0}

    def test_should_respond_200_for_a_waiting_task_instance(self, test_client, dag_maker, session):
        self.add_waiting_task_instances(dag_maker, session, timeout_at=TIMEOUT_AT)

        response = test_client.get(EVENT_WAITS_PATH, params={"task_id": WAIT_TASK_ID, "map_index": -1})

        assert response.status_code == 200
        assert response.json() == {
            "event_waits": [_build_expected_wait(timeout_at=from_datetime_to_zulu_without_ms(TIMEOUT_AT))],
            "total_entries": 1,
        }

    def test_should_respond_200_with_the_event_for_a_resumed_task_instance(
        self, test_client, dag_maker, session
    ):
        (event,) = self.add_events(session, num=1)
        (task_instance,) = self.add_waiting_task_instances(dag_maker, session, timeout_at=TIMEOUT_AT)
        self.resume_with(session, event, task_instance)

        response = test_client.get(EVENT_WAITS_PATH)

        assert response.status_code == 200
        assert response.json() == {
            "event_waits": [
                _build_expected_wait(
                    waiting=False,
                    resolved_at=from_datetime_to_zulu_without_ms(RESOLVED_AT),
                    event_id=event.id,
                )
            ],
            "total_entries": 1,
        }

    def test_should_respond_200_for_a_wait_that_timed_out(self, test_client, dag_maker, session):
        (task_instance,) = self.add_waiting_task_instances(dag_maker, session, timeout_at=TIMEOUT_AT)
        # As the scheduler leaves a task instance whose wait timed out: resumed, by no event.
        task_instance.state = TaskInstanceState.SCHEDULED
        session.commit()

        response = test_client.get(EVENT_WAITS_PATH)

        assert response.status_code == 200
        assert response.json() == {"event_waits": [_build_expected_wait(waiting=False)], "total_entries": 1}

    @pytest.mark.parametrize("map_index", [0, 1])
    def test_should_return_the_wait_of_one_mapped_task_instance(
        self, test_client, dag_maker, session, map_index
    ):
        task_instances = self.add_waiting_task_instances(dag_maker, session, mapped=2)

        response = test_client.get(EVENT_WAITS_PATH, params={"task_id": WAIT_TASK_ID, "map_index": map_index})

        assert response.status_code == 200
        assert response.json() == {
            "event_waits": [
                _build_expected_wait(
                    map_index=map_index,
                    match={**WAIT_MATCH, "shard": str(map_index)},
                    **_build_region(task_instances[map_index]),
                )
            ],
            "total_entries": 1,
        }

    def test_should_respond_200_with_the_region_of_a_task_instance_inside_a_task_loop(
        self, test_client, dag_maker, session
    ):
        (task_instance,) = self.add_waiting_task_instances(dag_maker, session)
        region = self.place_in_loop_region(session, task_instance)

        response = test_client.get(EVENT_WAITS_PATH, params={"task_id": WAIT_TASK_ID, **region})

        assert response.status_code == 200
        assert response.json() == {"event_waits": [_build_expected_wait(**region)], "total_entries": 1}

    @pytest.mark.parametrize(
        ("path", "params", "expected"),
        [
            pytest.param(
                ALL_EVENT_WAITS_PATH,
                {},
                [("dag_a", 0), ("dag_a", 1), ("dag_b", -1), ("dag_c", -1), ("dag_d", -1)],
                id="every-dag-and-run",
            ),
            pytest.param("/dags/dag_a/dagRuns/~/eventWaits", {}, [("dag_a", 0), ("dag_a", 1)], id="dag"),
            pytest.param(f"/dags/dag_b/dagRuns/{RUN_ID}/eventWaits", {}, [("dag_b", -1)], id="dag-and-run"),
            pytest.param("/dags/~/dagRuns/another_run/eventWaits", {}, [], id="run"),
            pytest.param(ALL_EVENT_WAITS_PATH, {"task_id": "other_wait"}, [("dag_b", -1)], id="task_id"),
            pytest.param(ALL_EVENT_WAITS_PATH, {"map_index": 1}, [("dag_a", 1)], id="map_index"),
            pytest.param(
                ALL_EVENT_WAITS_PATH,
                {"map_index": -1},
                [("dag_b", -1), ("dag_c", -1), ("dag_d", -1)],
                id="map_index-of-unmapped",
            ),
            pytest.param(
                ALL_EVENT_WAITS_PATH, {"region_id": str(LOOP_REGION_ID)}, [("dag_d", -1)], id="region_id"
            ),
            pytest.param(
                ALL_EVENT_WAITS_PATH,
                {"region_id": str(LOOP_REGION_ID), "region_index": LOOP_ITERATION},
                [("dag_d", -1)],
                id="region_id-and-region_index",
            ),
            pytest.param(
                ALL_EVENT_WAITS_PATH,
                {"region_id": str(LOOP_REGION_ID), "region_index": LOOP_ITERATION + 1},
                [],
                id="region_id-and-another-region_index",
            ),
            pytest.param(ALL_EVENT_WAITS_PATH, {"source": "dbt_cloud"}, [("dag_b", -1)], id="source"),
            pytest.param(ALL_EVENT_WAITS_PATH, {"type": "job.completed"}, [("dag_b", -1)], id="type"),
            pytest.param(ALL_EVENT_WAITS_PATH, {"resolved": True}, [("dag_b", -1)], id="resolved"),
            pytest.param(
                ALL_EVENT_WAITS_PATH,
                {"resolved": False},
                [("dag_a", 0), ("dag_a", 1), ("dag_c", -1), ("dag_d", -1)],
                id="not-resolved",
            ),
            pytest.param(
                ALL_EVENT_WAITS_PATH,
                {"waiting": True},
                [("dag_a", 0), ("dag_a", 1), ("dag_d", -1)],
                id="waiting",
            ),
            pytest.param(
                ALL_EVENT_WAITS_PATH, {"waiting": False}, [("dag_b", -1), ("dag_c", -1)], id="not-waiting"
            ),
            pytest.param(
                ALL_EVENT_WAITS_PATH,
                {"waiting": True, "source": SOURCE, "type": WAIT_TYPE},
                [("dag_a", 0), ("dag_a", 1), ("dag_d", -1)],
                id="parked-for-a-kind-of-event",
            ),
            pytest.param(ALL_EVENT_WAITS_PATH, {"limit": 2}, [("dag_a", 0), ("dag_a", 1)], id="limit"),
            pytest.param(
                ALL_EVENT_WAITS_PATH, {"limit": 2, "offset": 3}, [("dag_c", -1), ("dag_d", -1)], id="offset"
            ),
        ],
    )
    def test_filters(self, test_client, dag_maker, session, path, params, expected):
        self.add_waits_of_four_dags(dag_maker, session)

        response = test_client.get(path, params=params)

        assert response.status_code == 200
        # Every wait was created at the same moment, so they come in the order of their task instance ids.
        assert self.get_dags_and_map_indexes(response) == expected
        assert response.json()["total_entries"] == (5 if "limit" in params else len(expected))

    def test_should_respond_400_for_a_region_index_without_its_region(self, test_client):
        response = test_client.get(EVENT_WAITS_PATH, params={"region_index": 0})

        assert response.status_code == 400
        assert response.json()["detail"] == "region_index requires region_id"

    @pytest.mark.parametrize("field", ["source", "type"])
    def test_should_respond_422_for_a_filter_value_that_no_event_can_have(self, test_client, field):
        response = test_client.get(EVENT_WAITS_PATH, params={field: "has space"})

        assert response.status_code == 422
        assert response.json()["detail"][0]["loc"] == ["query", field]

    @pytest.mark.parametrize(
        ("readable_dags", "expected"),
        [
            pytest.param({"dag_a"}, [("dag_a", 0), ("dag_a", 1)], id="one-readable-dag"),
            pytest.param(
                {"dag_a", "dag_b"}, [("dag_a", 0), ("dag_a", 1), ("dag_b", -1)], id="two-readable-dags"
            ),
            pytest.param(set(), [], id="no-readable-dags"),
        ],
    )
    @mock.patch(GET_AUTHORIZED_DAG_IDS, autospec=True)
    def test_returns_only_the_waits_of_readable_dags(
        self, mock_get_authorized_dag_ids, test_client, dag_maker, session, readable_dags, expected
    ):
        mock_get_authorized_dag_ids.return_value = readable_dags
        self.add_waits_of_four_dags(dag_maker, session)

        response = test_client.get(ALL_EVENT_WAITS_PATH)

        assert response.status_code == 200
        assert self.get_dags_and_map_indexes(response) == expected
        assert response.json()["total_entries"] == len(expected)
        mock_get_authorized_dag_ids.assert_called_once_with(mock.ANY, user=mock.ANY, method="GET")

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.parametrize(
        ("teams", "expected"),
        [
            pytest.param(["team_b"], [("dag_b", -1)], id="team-of-one-dag"),
            pytest.param(["team_without_dags"], [], id="team-without-dags"),
        ],
    )
    def test_returns_only_the_waits_of_the_dags_of_a_team(
        self, test_client, dag_maker, session, teams, expected
    ):
        self.add_waits_of_four_dags(dag_maker, session)
        bundle = DagBundleModel(name="bundle_of_team_b")
        bundle.teams.append(Team(name="team_b"))
        session.add(bundle)
        session.flush()
        session.execute(update(DagModel).where(DagModel.dag_id == "dag_b").values(bundle_name=bundle.name))
        session.commit()

        try:
            response = test_client.get(ALL_EVENT_WAITS_PATH, params={"teams": teams})

            assert response.status_code == 200
            assert self.get_dags_and_map_indexes(response) == expected
            assert response.json()["total_entries"] == len(expected)
        finally:
            clear_db_dags()
            clear_db_dag_bundles()
            clear_db_teams()

    @pytest.mark.parametrize(
        ("order_by", "expected_dags"),
        [
            pytest.param(None, ["dag_b", "dag_c", "dag_a"], id="created_at-by-default"),
            pytest.param("created_at", ["dag_b", "dag_c", "dag_a"], id="created_at"),
            pytest.param("-created_at", ["dag_a", "dag_c", "dag_b"], id="created_at-descending"),
            pytest.param("-resolved_at", ["dag_c", "dag_a", "dag_b"], id="resolved_at-descending"),
            pytest.param("task_id", ["dag_c", "dag_a", "dag_b"], id="task_id"),
            pytest.param("source", ["dag_a", "dag_b", "dag_c"], id="source"),
            pytest.param("-type", ["dag_b", "dag_a", "dag_c"], id="type-descending"),
        ],
    )
    def test_order_by(self, test_client, dag_maker, session, order_by, expected_dags):
        (event,) = self.add_events(session, num=1)
        waits = {}
        for index, (dag_id, task_id, source, wait_type) in enumerate(
            [
                ("dag_a", "wait_2", "source_1", "type_2"),
                ("dag_b", "wait_3", "source_2", "type_3"),
                ("dag_c", "wait_1", "source_3", "type_1"),
            ]
        ):
            (task_instance,) = self.add_waiting_task_instances(
                dag_maker, session, dag_id=dag_id, task_id=task_id, source=source, wait_type=wait_type
            )
            self.resume_with(session, event, task_instance)
            waits[dag_id] = session.get(EventWait, task_instance.id)
            # Resolved in the order dag_b, dag_a, dag_c.
            waits[dag_id].resolved_at = RESOLVED_AT + timedelta(minutes=(1, 0, 2)[index])
        waits["dag_b"].created_at = PARKED_AT - timedelta(minutes=2)
        waits["dag_c"].created_at = PARKED_AT - timedelta(minutes=1)
        session.commit()

        response = test_client.get(ALL_EVENT_WAITS_PATH, params={"order_by": order_by} if order_by else {})

        assert response.status_code == 200
        assert [wait["dag_id"] for wait in response.json()["event_waits"]] == expected_dags

    def test_order_by_raises_400_for_invalid_attr(self, test_client):
        response = test_client.get(EVENT_WAITS_PATH, params={"order_by": "match"})

        assert response.status_code == 400
        assert response.json()["detail"] == (
            "Ordering with 'match' is disallowed or the attribute does not exist on the model"
        )

    def test_should_not_list_the_wait_of_an_earlier_attempt(self, test_client, dag_maker, session):
        (first_attempt,) = self.add_waiting_task_instances(dag_maker, session)
        first_attempt.prepare_db_for_next_try(session)
        session.commit()

        response = test_client.get(ALL_EVENT_WAITS_PATH)

        assert response.status_code == 200
        assert response.json() == {"event_waits": [], "total_entries": 0}
        assert session.scalar(select(EventWait.ti_id)) == first_attempt.id

    def test_should_not_issue_a_query_per_wait(self, test_client, dag_maker, session):
        self.add_waits_of_four_dags(dag_maker, session)

        # The Dags the caller may read, the number of waits and the page of waits with their task
        # instances. Neither the Dag runs nor the events of the waits are loaded.
        with assert_queries_count(3):
            response = test_client.get(ALL_EVENT_WAITS_PATH)

        assert response.status_code == 200
        assert response.json()["total_entries"] == 5

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(EVENT_WAITS_PATH)
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(EVENT_WAITS_PATH)
        assert response.status_code == 403
