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

"""
Supervisor schema version 2027-02-28.

New bodies in this version:

- ``HITLDetailResponseResult``: the supervisor's reply when a running task reads its own
  Human-in-the-loop response.
- ``AwaitEventTask``: the task asks to be parked in ``awaiting_event`` until a matching event
  arrives. The ``awaiting_event`` member of the task instance state enums comes with it.
"""

from __future__ import annotations

from typing import Any

from cadwyn import (
    RequestInfo,
    ResponseInfo,
    VersionChange,
    convert_request_to_next_version_for,
    convert_response_to_previous_version_for,
    enum,
    schema,
)

from airflow.sdk.api.datamodels._generated import (
    DagRun,
    DagRunType,
    TIRunContext,
    TISuccessStatePayload,
    VariableResponse,
)
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import (
    DagRunResult,
    ErrorResponse,
    PreviousDagRunResult,
    PutVariable,
    StartupDetails,
)


class AddExecutionTimeoutToSupervisorTIRunContext(VersionChange):
    """
    Add the ``execution_timeout`` field carrying the task's timeout, which the supervisor enforces.

    The supervisor-schema mirror of the execution API's ``AddExecutionTimeoutToTIRunContext``,
    named apart so the two migrations are not confused.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("execution_timeout").didnt_exist,
    )


class AddExternalClearTargetToSucceedTask(VersionChange):
    """
    Add the ``external_clear_target`` a task reports with its success, for cross-Dag clears.

    The supervisor-schema mirror of the execution API's ``AddExternalClearTargetField``.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        # SucceedTask inherits the field, and Cadwyn only removes a field from the class that declares it.
        schema(TISuccessStatePayload).field("external_clear_target").didnt_exist,
    )


class MakeSupervisorVariableValueNonNullable(VersionChange):
    """
    Make the Variable value non-nullable in ``VariableResult`` and ``PutVariable``.

    The supervisor-schema mirror of the execution API's ``MakeVariableValueNonNullable``,
    named apart so the two migrations are not confused.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        # VariableResult (and TIRunContext.variables) inherit the field from the generated
        # VariableResponse, and Cadwyn only changes a field on the class that declares it.
        schema(VariableResponse).field("value").had(type=str | None),
        schema(PutVariable).field("value").had(type=str | None),
    )

    @convert_request_to_next_version_for(PutVariable)  # type: ignore[arg-type]
    def store_null_value_as_none_string(request: RequestInfo) -> None:
        """Keep the old behavior of storing ``str(None)`` when an older runtime sets null."""
        if "value" in request.body and request.body["value"] is None:
            request.body["value"] = "None"


class AddXComBackendErrorType(VersionChange):
    """Report a failure of the configured XCom backend under its own error type."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (enum(ErrorType).didnt_have("XCOM_BACKEND_ERROR"),)

    @convert_response_to_previous_version_for(ErrorResponse)  # type: ignore[arg-type]
    def report_as_a_generic_error(response: ResponseInfo = None) -> None:  # type: ignore[assignment]
        """Report the failure as a generic one to a runtime whose version has no type for it."""
        if response.body.get("error") == ErrorType.XCOM_BACKEND_ERROR.value:
            response.body["error"] = ErrorType.GENERIC_ERROR.value


def _downgrade_event_triggered_dag_run(dag_run: dict[str, Any]) -> None:
    dag_run.pop("triggering_events", None)
    # An older runtime validates run_type against its own DagRunType, which has no
    # event_triggered member; a manual run is the closest thing it can represent.
    if dag_run.get("run_type") == DagRunType.EVENT_TRIGGERED.value:
        dag_run["run_type"] = DagRunType.MANUAL.value


class AddTriggeringEventsToSupervisorDagRun(VersionChange):
    """
    Add ``triggering_events`` to the Dag run, and the ``event_triggered`` run type that carries them.

    The supervisor-schema mirror of the execution API's ``AddTriggeringEventsToDagRun``.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        # DagRunResult inherits the field, and Cadwyn only removes a field from the class that declares it.
        schema(DagRun).field("triggering_events").didnt_exist,
        enum(DagRunType).didnt_have("EVENT_TRIGGERED"),
    )

    # DagRun forbids unknown fields, so its older shape rejects a head body rather than dropping the
    # field from it. A converter is looked up by the type of the message, never of a model nested
    # in it, so every body that carries a Dag run needs its own.
    @convert_response_to_previous_version_for(StartupDetails)  # type: ignore[arg-type]
    def downgrade_dag_run_in_startup_details(response: ResponseInfo) -> None:
        """Strip ``triggering_events`` and the new run type from the task's Dag run."""
        _downgrade_event_triggered_dag_run(response.body["ti_context"]["dag_run"])

    @convert_response_to_previous_version_for(DagRunResult)  # type: ignore[arg-type]
    def downgrade_dag_run_result(response: ResponseInfo) -> None:
        """Strip the same fields from a Dag run the task asked for."""
        _downgrade_event_triggered_dag_run(response.body)

    @convert_response_to_previous_version_for(PreviousDagRunResult)  # type: ignore[arg-type]
    def downgrade_previous_dag_run_result(response: ResponseInfo) -> None:
        """Strip the same fields from the previous Dag run, which may be null."""
        if (dag_run := response.body.get("dag_run")) is not None:
            _downgrade_event_triggered_dag_run(dag_run)
