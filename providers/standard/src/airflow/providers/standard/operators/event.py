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

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, NoReturn

from airflow.providers.standard.version_compat import BaseOperator
from airflow.sdk import EventSubscription
from airflow.sdk.exceptions import EventTimeoutError

if TYPE_CHECKING:
    from datetime import timedelta

    from airflow.providers.common.compat.sdk import Context


def validate_wait_subscription(subscription: Any) -> None:
    """
    Check that ``subscription`` can be waited on, so a mistake fails the Dag's import and not every run.

    :raises TypeError: When it is not an :class:`~airflow.sdk.EventSubscription`.
    :raises ValueError: When it has a ``conf`` mapping, which only a subscription that starts a run uses.
    """
    if not isinstance(subscription, EventSubscription):
        raise TypeError(f"subscription must be an EventSubscription, got {type(subscription).__name__}")
    if subscription.conf:
        raise ValueError(
            "A subscription a task waits on cannot have a conf mapping: conf entries are filled "
            "from the event only when the subscription is the schedule of a Dag"
        )


def raise_for_error_event(event: dict[str, Any]) -> None:
    """
    Raise the error a wait was resumed with; do nothing when it was resumed with an event.

    :raises EventTimeoutError: When the wait timed out.
    :raises RuntimeError: For any other error.
    """
    if "error" not in event:
        return
    if event.get("error_type") == "timeout":
        raise EventTimeoutError(event["error"])
    raise RuntimeError(f"The wait for an event failed: {event['error']}")


class WaitForEventOperator(BaseOperator):
    """
    Wait until Airflow receives an event that matches ``subscription``.

    The task waits in the ``awaiting_event`` state. It holds no worker slot and no trigger. When a
    matching event arrives the task succeeds and returns the event, as a dict with the keys ``id``,
    ``source``, ``type``, ``keys``, ``payload``, ``occurred_at`` and ``received_at``.

    An event matches when it was received after the ``run_after`` of the task's Dag run, even if the
    task started to wait later. The earliest such event is used.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:WaitForEventOperator`

    :param subscription: The events to wait for. It is not templated: a ``match`` value is compared
        as it is written, and a :class:`~airflow.sdk.FromRun` value in ``match`` is read from the conf
        of the task's Dag run. It cannot have a ``conf`` mapping.
    :param timeout: How long to wait before the task fails with
        :class:`~airflow.sdk.exceptions.EventTimeoutError`. ``None`` waits without a limit.
    """

    def __init__(
        self,
        *,
        subscription: EventSubscription,
        timeout: timedelta | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        validate_wait_subscription(subscription)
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

    def execute_complete(self, context: Context, event: dict[str, Any]) -> dict[str, Any]:
        """Return the event the wait was resumed with, or raise when it was resumed with an error."""
        raise_for_error_event(event)
        return event
