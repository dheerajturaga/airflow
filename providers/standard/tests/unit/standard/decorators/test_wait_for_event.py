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

import datetime
from typing import Any

import pytest
import structlog

from tests_common.test_utils.version_compat import AIRFLOW_V_3_5_PLUS

if not AIRFLOW_V_3_5_PLUS:
    pytest.skip("@task.wait_for_event needs Airflow 3.5+", allow_module_level=True)

from airflow.providers.standard.operators.hitl import request_input
from airflow.sdk import DAG, EventSubscription, FromRun, task
from airflow.sdk.api.datamodels._generated import TIEventWaitSubscription
from airflow.sdk.exceptions import EventTimeoutError
from airflow.sdk.execution_time.comms import AwaitEventTask, CreateHITLDetailPayload, SetXCom
from airflow.sdk.execution_time.task_runner import run
from airflow.sdk.serde import deserialize, serialize
from airflow.serialization.definitions.event import SerializedEventSubscription, SerializedFromRun
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.state import TaskInstanceState

RECEIVED_AT = datetime.datetime(2026, 11, 30, 12, 0, tzinfo=datetime.UTC)
TIMEOUT_EVENT = {
    "error": "The wait for an event timed out before a matching event was received.",
    "error_type": "timeout",
}


def build_subscription() -> EventSubscription:
    return EventSubscription(
        source="github",
        type="check_suite.completed",
        match={"repo": "apache/airflow", "pr_number": FromRun("pr_number")},
    )


def build_event() -> dict[str, Any]:
    """Build the event the scheduler puts in next_kwargs (airflow.events.waits.build_resume_payload)."""
    return {
        "id": 7,
        "source": "github",
        "type": "check_suite.completed",
        "keys": {"repo": "apache/airflow", "pr_number": "42"},
        "payload": {"conclusion": "success"},
        "occurred_at": None,
        "received_at": RECEIVED_AT,
    }


def run_task(ti):
    return run(ti, context=ti.get_template_context(), log=structlog.get_logger())


def resume_task(ti, park_msg: AwaitEventTask, event: dict[str, Any]) -> None:
    """Set up ``ti`` the way the server hands back a task whose wait is over."""
    ti._ti_context_from_server.next_method = park_msg.next_method
    # handle_event_submit keeps the parked kwargs and adds the event as ``event``.
    ti._ti_context_from_server.next_kwargs = {**(park_msg.next_kwargs or {}), "event": serialize(event)}


def get_return_values(mock_supervisor_comms) -> list[Any]:
    # Some callers pass the message positionally, others as msg=.
    messages = (
        c.kwargs.get("msg", c.args[0] if c.args else None) for c in mock_supervisor_comms.send.call_args_list
    )
    values: list[Any] = [
        msg.value for msg in messages if isinstance(msg, SetXCom) and msg.key == "return_value"
    ]
    return [deserialize(value) for value in values]


class TestWaitForEventDecorator:
    def test_run_parks_the_task_without_calling_the_function(self, create_runtime_ti, mock_supervisor_comms):
        calls = []

        @task.wait_for_event(subscription=build_subscription(), timeout=datetime.timedelta(hours=2))
        def report_checks(event):
            calls.append(event)

        with DAG(dag_id="wait_dag", schedule=None):
            op = report_checks().operator
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": 42})

        state, msg, error = run_task(ti)

        assert (state, error) == (TaskInstanceState.AWAITING_EVENT, None)
        assert msg == AwaitEventTask(
            timeout=datetime.timedelta(hours=2),
            next_method="execute_complete",
            next_kwargs=serialize({}),
            subscription=TIEventWaitSubscription(
                source="github",
                type="check_suite.completed",
                match={"repo": "apache/airflow", "pr_number": "42"},
            ),
        )
        assert calls == []
        assert op.operator_name == "@task.wait_for_event"

    def test_resumed_task_calls_the_function_with_the_event(self, create_runtime_ti, mock_supervisor_comms):
        @task.wait_for_event(subscription=build_subscription())
        def report_checks(event, prefix):
            return {"summary": f"{prefix}{event['payload']['conclusion']}", "event": event}

        with DAG(dag_id="wait_dag", schedule=None):
            op = report_checks(prefix="checks: ").operator
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        resume_task(ti, park_msg, build_event())

        state, _, error = run_task(ti)

        assert (state, error) == (TaskInstanceState.SUCCESS, None)
        assert get_return_values(mock_supervisor_comms) == [
            {"summary": "checks: success", "event": build_event()}
        ]

    def test_resumed_task_fails_when_the_wait_timed_out(self, create_runtime_ti, mock_supervisor_comms):
        calls = []

        @task.wait_for_event(subscription=build_subscription(), timeout=datetime.timedelta(seconds=1))
        def report_checks(event):
            calls.append(event)

        with DAG(dag_id="wait_dag", schedule=None):
            op = report_checks().operator
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        resume_task(ti, park_msg, TIMEOUT_EVENT)

        state, _, error = run_task(ti)

        assert state == TaskInstanceState.FAILED
        assert isinstance(error, EventTimeoutError)
        assert calls == []

    def test_function_cannot_ask_for_input(self, create_runtime_ti, mock_supervisor_comms):
        @task.wait_for_event(subscription=build_subscription())
        def approve_deploy(event):
            return request_input(subject="Deploy?", options=["yes", "no"])

        with DAG(dag_id="wait_dag", schedule=None):
            op = approve_deploy().operator
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        resume_task(ti, park_msg, build_event())

        state, _, error = run_task(ti)

        assert state == TaskInstanceState.FAILED
        assert isinstance(error, TypeError)
        assert str(error) == (
            "request_input() was called from @task.wait_for_event, which cannot resume it: the task "
            "would not run its Python callable again with the answer."
        )
        # Refused before the request was written, so no reviewer is asked a question nobody reads.
        sent = [
            c.kwargs.get("msg", c.args[0] if c.args else None)
            for c in mock_supervisor_comms.send.call_args_list
        ]
        assert not any(isinstance(msg, CreateHITLDetailPayload) for msg in sent)

    def test_function_takes_only_the_arguments_it_declares(self, create_runtime_ti, mock_supervisor_comms):
        @task.wait_for_event(subscription=build_subscription())
        def count_events(number):
            return number + 1

        with DAG(dag_id="wait_dag", schedule=None):
            op = count_events(number=1).operator
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        resume_task(ti, park_msg, build_event())

        state, _, error = run_task(ti)

        assert (state, error) == (TaskInstanceState.SUCCESS, None)
        assert get_return_values(mock_supervisor_comms) == [2]

    def test_function_with_var_keyword_arguments_gets_the_event(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        @task.wait_for_event(subscription=build_subscription())
        def read_event_id(**kwargs):
            return kwargs["event"]["id"]

        with DAG(dag_id="wait_dag", schedule=None):
            op = read_event_id().operator
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        resume_task(ti, park_msg, build_event())

        state, _, error = run_task(ti)

        assert (state, error) == (TaskInstanceState.SUCCESS, None)
        assert get_return_values(mock_supervisor_comms) == [7]

    def test_call_keeps_only_its_own_arguments(self):
        @task.wait_for_event(subscription=build_subscription())
        def report_checks(event, prefix):
            return None

        with DAG(dag_id="wait_dag", schedule=None):
            op = report_checks(prefix="checks: ").operator

        assert op.op_kwargs == {"prefix": "checks: "}

    def test_call_cannot_pass_the_event(self):
        @task.wait_for_event(subscription=build_subscription())
        def report_checks(event):
            return None

        with DAG(dag_id="wait_dag", schedule=None):
            with pytest.raises(ValueError, match="'event' of a @task.wait_for_event function"):
                report_checks(event={"id": 1})

    def test_call_still_needs_the_other_required_arguments(self):
        @task.wait_for_event(subscription=build_subscription())
        def report_checks(event, prefix):
            return None

        with DAG(dag_id="wait_dag", schedule=None):
            with pytest.raises(TypeError, match="missing a required argument: 'prefix'"):
                report_checks()

    def test_decorator_rejects_a_subscription_with_a_conf_mapping(self):
        @task.wait_for_event(
            subscription=EventSubscription(source="github", type="push", conf={"sha": "after"})
        )
        def report_push(event):
            return None

        with DAG(dag_id="wait_dag", schedule=None):
            with pytest.raises(ValueError, match="cannot have a conf mapping"):
                report_push()

    @pytest.mark.parametrize("mapped", [False, True], ids=["unmapped", "mapped"])
    def test_serialized_dag_lists_the_wait_subscription(self, mapped):
        subscription = build_subscription()

        @task.wait_for_event(subscription=subscription)
        def report_checks(event, prefix):
            return None

        with DAG(dag_id="wait_dag", schedule=None) as dag:
            if mapped:
                report_checks.expand(prefix=["a", "b"])
            else:
                assert report_checks(prefix="a").operator.event_wait_subscriptions == [subscription]

        serialized = DagSerialization.to_dict(dag)

        assert LazyDeserializedDAG(data=serialized).event_wait_subscriptions == [
            (
                "report_checks",
                SerializedEventSubscription(
                    source="github",
                    type="check_suite.completed",
                    match={"repo": "apache/airflow", "pr_number": SerializedFromRun(key="pr_number")},
                ),
            )
        ]
        assert DagSerialization.from_dict(serialized).task_dict.keys() == {"report_checks"}

    def test_mapped_task_calls_the_function_with_the_event(self, create_runtime_ti, mock_supervisor_comms):
        @task.wait_for_event(subscription=build_subscription())
        def report_checks(event, prefix):
            return f"{prefix}{event['id']}"

        with DAG(dag_id="wait_dag", schedule=None):
            op = report_checks.expand(prefix=["first: ", "second: "]).operator
        ti = create_runtime_ti(dag_id="wait_dag", task=op, map_index=1, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        assert isinstance(park_msg, AwaitEventTask)
        resume_task(ti, park_msg, build_event())

        state, _, error = run_task(ti)

        assert (state, error) == (TaskInstanceState.SUCCESS, None)
        assert get_return_values(mock_supervisor_comms) == ["second: 7"]
