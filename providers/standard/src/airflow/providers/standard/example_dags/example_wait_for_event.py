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
"""Example Dags demonstrating tasks that wait for an event."""

from __future__ import annotations

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.standard.version_compat import AIRFLOW_V_3_5_PLUS

if not AIRFLOW_V_3_5_PLUS:
    raise AirflowOptionalProviderFeatureException("Waiting for events needs Airflow 3.5+.")

from datetime import timedelta
from typing import Any

from airflow.providers.standard.operators.event import WaitForEventOperator
from airflow.sdk import DAG, EventSubscription, FromRun, task

with DAG(
    dag_id="example_wait_for_event",
    schedule=None,
    tags=["example", "events"],
):
    # [START howto_operator_wait_for_event]
    wait_for_export = WaitForEventOperator(
        task_id="wait_for_export",
        subscription=EventSubscription(
            source="warehouse",
            type="export.finished",
            match={"dataset": "orders"},
        ),
        timeout=timedelta(hours=2),
    )
    # [END howto_operator_wait_for_event]

    # [START howto_operator_wait_for_event_result]
    @task
    def load_export(event: dict[str, Any]) -> str:
        location = event["payload"].get("location", "unknown")
        print(f"Event {event['id']} was received at {event['received_at']}, export is at {location}")
        return location

    load_export(wait_for_export.output)
    # [END howto_operator_wait_for_event_result]

    # [START howto_decorator_wait_for_event]
    @task.wait_for_event(
        subscription=EventSubscription(
            source="warehouse",
            type="export.verified",
            match={"dataset": "orders"},
        ),
        timeout=timedelta(minutes=30),
    )
    def report_verification(event: dict[str, Any]) -> str:
        return f"Export of {event['keys']['dataset']} verified, row count {event['payload'].get('rows')}"

    report_verification()
    # [END howto_decorator_wait_for_event]


# [START howto_operator_wait_for_event_from_run]
preview_requested = EventSubscription(
    source="github",
    type="pull_request.labeled",
    match={"repo": "apache/airflow", "label": "preview"},
    conf={"pr_number": "pull_request.number"},
)

with DAG(
    dag_id="example_wait_for_event_from_run",
    schedule=preview_requested,
    tags=["example", "events"],
):

    @task
    def build_preview(triggering_events: list | None = None) -> None:
        # The list is empty in a run that no event started, such as a manual run with
        # {"pr_number": ...} in its conf.
        for event in triggering_events or []:
            print(f"Building a preview for {event.keys['repo']}, requested by event {event.id}")

    wait_for_checks = WaitForEventOperator(
        task_id="wait_for_checks",
        subscription=EventSubscription(
            source="github",
            type="check_suite.completed",
            match={"repo": "apache/airflow", "pr_number": FromRun("pr_number")},
        ),
        timeout=timedelta(hours=2),
    )

    build_preview() >> wait_for_checks
# [END howto_operator_wait_for_event_from_run]
