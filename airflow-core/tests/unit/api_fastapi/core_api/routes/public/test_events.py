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
from datetime import timedelta
from unittest import mock

import pytest
import time_machine
from sqlalchemy import func, inspect, select

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.managers.models.resource_details import DagDetails, EventDetails
from airflow.api_fastapi.core_api.services.public.events import serialize_event_summaries
from airflow.events.limits import source_rate_limiter
from airflow.events.validation import MAX_EVENT_KEYS_SIZE
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.event import Event, EventDagRunQueue, EventSubscriptionKind, EventSubscriptionModel
from airflow.models.log import Log
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_events, clear_db_logs, clear_db_runs
from tests_common.test_utils.format_datetime import from_datetime_to_zulu_without_ms
from tests_common.test_utils.logs import check_last_log

pytestmark = pytest.mark.db_test

DEFAULT_DATE = timezone.datetime(2026, 1, 2, 3, 4, 5)
SOURCE = "github"
TYPE = "pull_request.labeled"
DAG_ID = "event_dag"
RUN_ID = "event_run"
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


def _build_expected_event_summary(event: Event, triggered_dagruns: list[dict] | None = None) -> dict:
    return {
        "id": event.id,
        "source": event.source,
        "type": event.type,
        "dedup_key": event.dedup_key,
        "keys": event.keys,
        "occurred_at": from_datetime_to_zulu_without_ms(event.occurred_at),
        "received_at": from_datetime_to_zulu_without_ms(event.received_at),
        "triggered_dagruns": triggered_dagruns or [],
    }


def _build_expected_event(event: Event, triggered_dagruns: list[dict] | None = None) -> dict:
    return {**_build_expected_event_summary(event, triggered_dagruns), "payload": event.payload}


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


class TestGetEvents(TestEvents):
    def test_should_respond_200(self, test_client, dag_maker, session):
        first, second = self.add_events(session)
        run_reference = self.add_event_triggered_run(dag_maker, session, second)

        # 4 rather than 3: resolving the caller's readable Dags, to narrow the triggered runs to them.
        with assert_queries_count(4):
            response = test_client.get("/events")

        assert response.status_code == 200
        assert response.json() == {
            "events": [
                _build_expected_event_summary(second, [run_reference]),
                _build_expected_event_summary(first),
            ],
            "total_entries": 2,
        }

    @mock.patch(SERIALIZE_EVENT_SUMMARIES, autospec=True)
    def test_should_not_load_the_payloads(self, mock_serialize_event_summaries, test_client, session):
        self.add_events(session)
        payload_loaded = []

        def serialize(events, *, readable_dag_ids):
            events = list(events)
            payload_loaded.extend("payload" not in inspect(event).unloaded for event in events)
            return serialize_event_summaries(events, readable_dag_ids=readable_dag_ids)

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

        # 3 rather than 2: resolving the caller's readable Dags, to narrow the triggered runs to them.
        with assert_queries_count(3):
            response = test_client.get(f"/events/{event.id}")

        assert response.status_code == 200
        assert response.json() == _build_expected_event(event, [run_reference])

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

    def test_should_respond_200_with_the_stored_event_for_a_repeated_delivery(self, test_client, session):
        first = test_client.post("/events", json=self.body)
        # The lookup that finds the duplicate also returns it, so the event is not selected again:
        # that lookup, the runs the event started, the caller's readable Dags and the audit log entry.
        with assert_queries_count(4):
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
                task_id="deploy",
                kind=EventSubscriptionKind.CANCEL.value,
                source=SOURCE,
                type="pull_request.closed",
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
        schedule, cancel = self.add_subscriptions(dag_maker, session)

        with assert_queries_count(4):
            response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions")

        assert response.status_code == 200
        assert response.json() == {
            "event_subscriptions": [
                self.build_expected_subscription(schedule),
                self.build_expected_subscription(cancel),
            ],
            "total_entries": 2,
        }

    def test_limit_and_offset(self, test_client, dag_maker, session):
        _, cancel = self.add_subscriptions(dag_maker, session)

        response = test_client.get(f"/dags/{DAG_ID}/eventSubscriptions", params={"limit": 1, "offset": 1})

        assert response.status_code == 200
        assert response.json() == {
            "event_subscriptions": [self.build_expected_subscription(cancel)],
            "total_entries": 2,
        }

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
