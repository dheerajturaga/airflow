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
    pytest.skip("WaitForEventOperator needs Airflow 3.5+", allow_module_level=True)

from airflow.providers.standard.operators.event import WaitForEventOperator
from airflow.sdk import DAG, EventSubscription, FromRun
from airflow.sdk.api.datamodels._generated import TIEventWaitSubscription
from airflow.sdk.exceptions import EventTimeoutError, TaskAwaitingEvent
from airflow.sdk.execution_time.comms import AwaitEventTask, SetXCom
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


class TestWaitForEventOperator:
    @pytest.mark.parametrize("timeout", [None, datetime.timedelta(hours=2)])
    def test_execute_parks_on_the_subscription(self, timeout):
        subscription = build_subscription()
        op = WaitForEventOperator(task_id="wait_for_checks", subscription=subscription, timeout=timeout)

        with pytest.raises(TaskAwaitingEvent) as parked:
            op.execute({})

        assert parked.value.subscription is subscription
        assert parked.value.timeout == timeout
        assert parked.value.method_name == "execute_complete"
        assert not parked.value.kwargs

    def test_run_parks_the_task_with_the_match_read_from_the_run_conf(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        op = WaitForEventOperator(
            task_id="wait_for_checks",
            subscription=build_subscription(),
            timeout=datetime.timedelta(hours=2),
        )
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

    def test_resumed_task_returns_the_event_as_its_xcom(self, create_runtime_ti, mock_supervisor_comms):
        op = WaitForEventOperator(task_id="wait_for_checks", subscription=build_subscription())
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        resume_task(ti, park_msg, build_event())

        state, _, error = run_task(ti)

        assert (state, error) == (TaskInstanceState.SUCCESS, None)
        assert get_return_values(mock_supervisor_comms) == [build_event()]

    def test_resumed_task_fails_when_the_wait_timed_out(self, create_runtime_ti, mock_supervisor_comms):
        op = WaitForEventOperator(
            task_id="wait_for_checks",
            subscription=build_subscription(),
            timeout=datetime.timedelta(seconds=1),
        )
        ti = create_runtime_ti(dag_id="wait_dag", task=op, conf={"pr_number": "42"})
        _, park_msg, _ = run_task(ti)
        resume_task(ti, park_msg, TIMEOUT_EVENT)

        state, _, error = run_task(ti)

        assert state == TaskInstanceState.FAILED
        assert isinstance(error, EventTimeoutError)
        assert str(error) == TIMEOUT_EVENT["error"]
        assert get_return_values(mock_supervisor_comms) == []

    @pytest.mark.parametrize(
        ("event", "expected_error", "message"),
        [
            pytest.param(TIMEOUT_EVENT, EventTimeoutError, "timed out before a matching event", id="timeout"),
            pytest.param(
                {"error": "the event store is gone", "error_type": "unknown"},
                RuntimeError,
                "The wait for an event failed: the event store is gone",
                id="other-error-type",
            ),
            pytest.param(
                {"error": "no type"},
                RuntimeError,
                "The wait for an event failed: no type",
                id="no-error-type",
            ),
        ],
    )
    def test_execute_complete_raises_for_an_error_event(self, event, expected_error, message):
        op = WaitForEventOperator(task_id="wait_for_checks", subscription=build_subscription())

        with pytest.raises(expected_error, match=message):
            op.execute_complete({}, event)

    def test_event_wait_subscriptions_declares_the_subscription(self):
        subscription = build_subscription()
        op = WaitForEventOperator(task_id="wait_for_checks", subscription=subscription)

        assert op.event_wait_subscriptions == [subscription]

    @pytest.mark.parametrize(
        ("subscription", "expected_error", "message"),
        [
            pytest.param(
                EventSubscription(source="github", type="push", conf={"sha": "after"}),
                ValueError,
                "cannot have a conf mapping",
                id="conf-mapping",
            ),
            pytest.param(
                {"source": "github", "type": "push"},
                TypeError,
                "subscription must be an EventSubscription, got dict",
                id="not-a-subscription",
            ),
        ],
    )
    def test_init_rejects_a_subscription_that_cannot_be_waited_on(
        self, subscription, expected_error, message
    ):
        with pytest.raises(expected_error, match=message):
            WaitForEventOperator(task_id="wait_for_checks", subscription=subscription)

    @pytest.mark.parametrize("mapped", [False, True], ids=["unmapped", "mapped"])
    def test_serialized_dag_lists_the_wait_subscription(self, mapped):
        with DAG(dag_id="wait_dag", schedule=None) as dag:
            if mapped:
                WaitForEventOperator.partial(
                    task_id="wait_for_checks", subscription=build_subscription()
                ).expand(timeout=[datetime.timedelta(minutes=5), datetime.timedelta(hours=1)])
            else:
                WaitForEventOperator(task_id="wait_for_checks", subscription=build_subscription())

        serialized = DagSerialization.to_dict(dag)

        assert LazyDeserializedDAG(data=serialized).event_wait_subscriptions == [
            (
                "wait_for_checks",
                SerializedEventSubscription(
                    source="github",
                    type="check_suite.completed",
                    match={"repo": "apache/airflow", "pr_number": SerializedFromRun(key="pr_number")},
                ),
            )
        ]
        assert DagSerialization.from_dict(serialized).task_dict.keys() == {"wait_for_checks"}
