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

import pytest

from airflow.sdk import DAG, EventSubscription, EventTriggeredTimetable, FromRun
from airflow.sdk.exceptions import AirflowTimetableInvalid

LABELED = EventSubscription(source="github", type="pull_request.labeled", match={"repo": "apache/airflow"})
FINISHED = EventSubscription(source="dbt_cloud", type="job.finished", conf={"job_id": "job.id"})
RUN_SCOPED = EventSubscription(
    source="github", type="pull_request.closed", match={"pr_number": FromRun("pr_number")}
)


def test_flags():
    timetable = EventTriggeredTimetable([LABELED])
    assert timetable.event_triggered is True
    assert timetable.asset_triggered is False
    assert timetable.asset_gated is False
    assert timetable.asset_condition is None
    assert timetable.can_be_scheduled is True
    assert timetable.active_runs_limit is None


@pytest.mark.parametrize(
    "subscriptions",
    [
        pytest.param([LABELED, FINISHED], id="list"),
        pytest.param((LABELED, FINISHED), id="tuple"),
        pytest.param(iter([LABELED, FINISHED]), id="iterator"),
    ],
)
def test_subscriptions_are_stored_as_a_list(subscriptions):
    timetable = EventTriggeredTimetable(subscriptions)
    assert timetable.event_subscriptions == [LABELED, FINISHED]


def test_rejects_non_subscription_members():
    with pytest.raises(TypeError, match="EventSubscription"):
        EventTriggeredTimetable([LABELED, "pull_request.labeled"])


def test_validate_accepts_schedule_subscriptions():
    EventTriggeredTimetable([LABELED, FINISHED]).validate()


@pytest.mark.parametrize(
    ("subscriptions", "message"),
    [
        pytest.param([], "at least one EventSubscription", id="empty"),
        pytest.param([RUN_SCOPED], "FromRun cannot be used in a schedule subscription", id="from_run"),
        pytest.param(
            [LABELED, RUN_SCOPED], "FromRun cannot be used in a schedule subscription", id="from_run_mixed"
        ),
    ],
)
def test_validate_rejects(subscriptions, message):
    with pytest.raises(AirflowTimetableInvalid, match=message):
        EventTriggeredTimetable(subscriptions).validate()


def test_dag_validate_rejects_from_run_in_schedule():
    dag = DAG("event-schedule", schedule=RUN_SCOPED)
    with pytest.raises(AirflowTimetableInvalid, match="FromRun cannot be used in a schedule subscription"):
        dag.validate()
