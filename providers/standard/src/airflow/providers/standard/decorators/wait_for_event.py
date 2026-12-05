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

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.standard.version_compat import AIRFLOW_V_3_5_PLUS

if not AIRFLOW_V_3_5_PLUS:
    raise AirflowOptionalProviderFeatureException("Waiting for events needs Airflow 3.5+.")

import inspect
from collections.abc import Callable, Collection, Mapping, Sequence
from typing import TYPE_CHECKING, Any, NoReturn

from airflow.providers.common.compat.sdk import DecoratedOperator, task_decorator_factory
from airflow.providers.standard.operators.event import raise_for_error_event, validate_wait_subscription
from airflow.providers.standard.operators.python import PythonOperator

if TYPE_CHECKING:
    from datetime import timedelta

    from airflow.providers.common.compat.sdk import Context, TaskDecorator
    from airflow.sdk import EventSubscription

_EVENT_ARGUMENT = "event"


def _accepts_event_argument(python_callable: Callable) -> bool:
    parameters = inspect.signature(python_callable).parameters
    return _EVENT_ARGUMENT in parameters or any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


class _WaitForEventDecoratedOperator(DecoratedOperator, PythonOperator):
    """
    Wait for an event, then call the wrapped Python callable with it.

    :param python_callable: A reference to an object that is callable. It is called once a matching
        event has arrived and receives the event as the keyword argument ``event``, if it takes one.
    :param op_kwargs: a dictionary of keyword arguments that will get unpacked
        in your function (templated)
    :param op_args: a list of positional arguments that will get unpacked when
        calling your callable (templated)
    :param subscription: The events to wait for. It is not templated: a ``match`` value is compared
        as it is written, and a :class:`~airflow.sdk.FromRun` value in ``match`` is read from the conf
        of the task's Dag run. It cannot have a ``conf`` mapping.
    :param timeout: How long to wait before the task fails with
        :class:`~airflow.sdk.exceptions.EventTimeoutError`. ``None`` waits without a limit.
    :param multiple_outputs: If set to True, the decorated function's return value will be unrolled to
        multiple XCom values. Dict will unroll to XCom values with its keys as XCom keys. Defaults to False.
    """

    template_fields: Sequence[str] = ("templates_dict", "op_args", "op_kwargs")
    template_fields_renderers = {"templates_dict": "json", "op_args": "py", "op_kwargs": "py"}

    custom_operator_name: str = "@task.wait_for_event"

    # ``execute`` starts the wait, so ``resume_with_input`` would wait for another event and drop the answer.
    supports_request_input = False

    def __init__(
        self,
        *,
        python_callable: Callable,
        op_args: Collection[Any],
        op_kwargs: Mapping[str, Any],
        subscription: EventSubscription,
        timeout: timedelta | None = None,
        **kwargs,
    ) -> None:
        validate_wait_subscription(subscription)
        if _EVENT_ARGUMENT in op_kwargs:
            raise ValueError(
                f"The argument {_EVENT_ARGUMENT!r} of a @task.wait_for_event function is the event the "
                "task waited for and cannot be passed in the call"
            )
        # DecoratedOperator checks at parse time that the call provides every required argument.
        # The event only exists once the wait is over, so it is stood in for during that check;
        # the operator keeps the arguments of the call itself, which PythonOperator stores.
        checked_op_kwargs = (
            {**op_kwargs, _EVENT_ARGUMENT: None} if _accepts_event_argument(python_callable) else op_kwargs
        )
        kwargs_to_upstream = {
            "python_callable": python_callable,
            "op_args": op_args,
            "op_kwargs": op_kwargs,
        }
        super().__init__(
            kwargs_to_upstream=kwargs_to_upstream,
            python_callable=python_callable,
            op_args=op_args,
            op_kwargs=checked_op_kwargs,
            **kwargs,
        )
        self.subscription = subscription
        self.timeout = timeout

    @property
    def event_wait_subscriptions(self) -> Sequence[EventSubscription]:
        """The subscription the task waits on, for the Dag processor to list with the Dag's subscriptions."""
        return [self.subscription]

    def execute(self, context: Context) -> NoReturn:
        self.wait_for_event(
            subscription=self.subscription,
            timeout=self.timeout,
            method_name="execute_complete",
        )

    def execute_complete(self, context: Context, event: dict[str, Any]) -> Any:
        """Call the wrapped callable with the event the wait was resumed with."""
        raise_for_error_event(event)
        self.op_kwargs = {**self.op_kwargs, _EVENT_ARGUMENT: event}
        return super().execute(context)


def wait_for_event_task(
    python_callable: Callable | None = None,
    multiple_outputs: bool | None = None,
    **kwargs,
) -> TaskDecorator:
    """
    Wrap a function into a task that waits for an event before the function runs.

    The task waits in the ``awaiting_event`` state, without holding a worker slot. The function is
    called once a matching event has arrived and receives it as the keyword argument ``event``: a
    dict with the keys ``id``, ``source``, ``type``, ``keys``, ``payload``, ``occurred_at`` and
    ``received_at``. Its return value is the task's XCom.

    Accepts kwargs for operator kwarg, among them ``subscription`` (required) and ``timeout``.
    Can be reused in a single Dag.

    :param python_callable: Function to decorate
    :param multiple_outputs: If set to True, the decorated function's return value will be unrolled to
        multiple XCom values. Dict will unroll to XCom values with its keys as XCom keys. Defaults to False.
    """
    return task_decorator_factory(
        python_callable=python_callable,
        multiple_outputs=multiple_outputs,
        decorated_operator_class=_WaitForEventDecoratedOperator,
        **kwargs,
    )
