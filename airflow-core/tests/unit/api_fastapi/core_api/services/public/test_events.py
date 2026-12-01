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

from airflow._shared.timezones import timezone
from airflow.api_fastapi.core_api.datamodels.events import EventResponse, EventSummaryResponse
from airflow.api_fastapi.core_api.services.public.events import serialize_event_summaries, serialize_events
from airflow.models.dagrun import DagRun
from airflow.models.event import Event
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

RECEIVED_AT = timezone.datetime(2026, 1, 2, 3, 4, 5)


def make_event_with_runs_of(*dag_ids: str) -> Event:
    event = Event(
        id=1,
        source="github",
        type="pull_request.labeled",
        dedup_key="delivery-1",
        keys={"repo": "apache/airflow"},
        payload={"pull_request": {"number": 42}},
        occurred_at=None,
        received_at=RECEIVED_AT,
    )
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
@pytest.mark.parametrize(
    ("serialize", "response_model"),
    [
        pytest.param(serialize_events, EventResponse, id="with-payload"),
        pytest.param(serialize_event_summaries, EventSummaryResponse, id="without-payload"),
    ],
)
def test_serialize_events_narrows_the_response_and_not_the_relationship(
    serialize, response_model, readable_dag_ids, expected_run_dags
):
    event = make_event_with_runs_of("dag_a", "dag_b")

    (response,) = serialize([event], readable_dag_ids=readable_dag_ids)

    assert type(response) is response_model
    assert response.id == event.id
    assert [run.dag_id for run in response.triggered_dagruns] == expected_run_dags
    assert [run.dag_id for run in event.triggered_dagruns] == ["dag_a", "dag_b"]
