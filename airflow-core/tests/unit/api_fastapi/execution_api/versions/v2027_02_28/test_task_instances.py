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

from datetime import timedelta

import pytest
from sqlalchemy import select

from airflow._shared.timezones import timezone
from airflow.models.event import Event, EventWait
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import task
from airflow.utils.state import State
from airflow.utils.types import DagRunType

from tests_common.test_utils.db import clear_db_events, clear_db_runs

pytestmark = pytest.mark.db_test

RUN_PATCH_BODY = {
    "state": "running",
    "hostname": "h",
    "unixname": "u",
    "pid": 1,
    "start_date": "2024-09-30T12:00:00Z",
}


@pytest.fixture
def old_ver_client(client):
    """Execution API version immediately before ``execution_timeout`` was added."""
    client.headers["Airflow-API-Version"] = "2026-10-30"
    return client


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_execution_timeout_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("execution_timeout" in context) == (version == "2027-02-28")


class TestExecutionTimeoutBackwardCompat:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture
    def stub_ti(self, dag_maker):
        with dag_maker("test_execution_timeout_compat_dag", serialized=True):

            @task.stub(execution_timeout=timedelta(seconds=90))
            def sleeper(): ...

            sleeper()

        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.flush()
        return ti

    def test_old_version_strips_execution_timeout(self, old_ver_client, stub_ti):
        response = old_ver_client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert "execution_timeout" not in response.json()

    def test_head_version_includes_execution_timeout(self, client, stub_ti):
        response = client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert response.json()["execution_timeout"] == 90.0


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_triggering_events_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    schemas = response.json()["components"]["schemas"]
    added = version == "2027-02-28"
    assert ("triggering_events" in schemas["DagRun"]["properties"]) is added
    assert ("EventDagRunReference" in schemas) is added
    assert ("event_triggered" in schemas["DagRunType"]["enum"]) is added


EVENT_DAG_ID = "test_triggering_events_compat_dag"
PREVIOUS_RUN_PARAMS = {"dag_id": EVENT_DAG_ID, "logical_date": "2026-01-10T00:00:00+00:00"}


def _assert_event_fields_stripped(dag_run: dict) -> None:
    assert "triggering_events" not in dag_run
    assert dag_run["run_type"] == "manual"


class TestTriggeringEventsBackwardCompat:
    def setup_method(self):
        clear_db_runs()
        clear_db_events()

    def teardown_method(self):
        clear_db_runs()
        clear_db_events()

    @pytest.fixture
    def event_triggered_ti(self, dag_maker, session):
        """A queued task instance of an event-triggered run, with a later run so ``/previous`` finds it."""
        with dag_maker(EVENT_DAG_ID, schedule=None, serialized=True):
            EmptyOperator(task_id="op")
        run = dag_maker.create_dagrun(run_id="run1", logical_date=timezone.datetime(2026, 1, 1))
        dag_maker.create_dagrun(run_id="run2", logical_date=timezone.datetime(2026, 1, 10))
        run.run_type = DagRunType.EVENT_TRIGGERED
        run.triggering_events.append(
            Event(source="github", type="pull_request.labeled", dedup_key="delivery-1", keys={}, payload={})
        )
        (ti,) = run.task_instances
        ti.state = State.QUEUED
        session.commit()
        return ti

    def test_old_version_downgrades_run_context_dag_run(self, old_ver_client, event_triggered_ti):
        response = old_ver_client.patch(
            f"/execution/task-instances/{event_triggered_ti.id}/run", json=RUN_PATCH_BODY
        )
        assert response.status_code == 200
        _assert_event_fields_stripped(response.json()["dag_run"])

    def test_head_version_keeps_run_context_dag_run(self, client, event_triggered_ti):
        response = client.patch(f"/execution/task-instances/{event_triggered_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        dag_run = response.json()["dag_run"]
        assert dag_run["run_type"] == "event_triggered"
        assert [event["source"] for event in dag_run["triggering_events"]] == ["github"]

    @pytest.mark.parametrize(
        ("path", "params"),
        [
            pytest.param(f"/execution/dag-runs/{EVENT_DAG_ID}/run1", {}, id="detail"),
            pytest.param("/execution/dag-runs/previous", PREVIOUS_RUN_PARAMS, id="previous"),
        ],
    )
    @pytest.mark.usefixtures("event_triggered_ti")
    def test_old_version_downgrades_bare_dag_run(self, old_ver_client, path, params):
        response = old_ver_client.get(path, params=params)
        assert response.status_code == 200
        assert response.json()["run_id"] == "run1"
        _assert_event_fields_stripped(response.json())

    @pytest.mark.parametrize(
        ("path", "params"),
        [
            pytest.param(f"/execution/dag-runs/{EVENT_DAG_ID}/run1", {}, id="detail"),
            pytest.param("/execution/dag-runs/previous", PREVIOUS_RUN_PARAMS, id="previous"),
        ],
    )
    @pytest.mark.usefixtures("event_triggered_ti")
    def test_head_version_keeps_bare_dag_run_type(self, client, path, params):
        """Bare DagRun routes keep the run type; they never load the events, so the list stays empty."""
        response = client.get(path, params=params)
        assert response.status_code == 200
        assert response.json()["run_id"] == "run1"
        assert response.json()["run_type"] == "event_triggered"
        assert response.json()["triggering_events"] == []


@pytest.mark.parametrize("version", ["2026-12-01", "2027-02-28"])
def test_awaiting_event_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    schemas = response.json()["components"]["schemas"]
    added = version == "2027-02-28"
    assert ("awaiting_event" in schemas["IntermediateTIState"]["enum"]) is added
    assert ("TIEventWaitSubscription" in schemas) is added
    assert ("subscription" in schemas.get("TIAwaitingEventStatePayload", {}).get("properties", {})) is added


class TestAwaitingEventStateBackwardCompat:
    def setup_method(self):
        clear_db_events()
        clear_db_runs()

    def teardown_method(self):
        clear_db_events()
        clear_db_runs()

    @pytest.mark.parametrize(
        ("version", "expected_status", "expected_state"),
        [
            pytest.param("2026-12-01", 422, State.RUNNING, id="version-before"),
            pytest.param("2027-02-28", 204, State.AWAITING_EVENT, id="version-that-added-it"),
        ],
    )
    def test_park_is_accepted_from_the_version_that_added_it(
        self, client, session, create_task_instance, version, expected_status, expected_state
    ):
        ti = create_task_instance(task_id="wait_for_checks", state=State.RUNNING, session=session)
        session.commit()
        client.headers["Airflow-API-Version"] = version

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={
                "state": "awaiting_event",
                "next_method": "execute_complete",
                "subscription": {"source": "github", "type": "check_suite.completed"},
            },
        )

        assert response.status_code == expected_status
        session.expire_all()
        assert session.get(TaskInstance, ti.id).state == expected_state
        assert len(session.scalars(select(EventWait)).all()) == (1 if expected_status == 204 else 0)
