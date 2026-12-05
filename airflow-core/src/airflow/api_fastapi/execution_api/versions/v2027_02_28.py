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

from typing import Any

from cadwyn import (
    RequestInfo,
    ResponseInfo,
    VersionChange,
    VersionChangeWithSideEffects,
    convert_request_to_next_version_for,
    convert_response_to_previous_version_for,
    endpoint,
    enum,
    schema,
)

from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
    DagRun,
    TIAwaitingEventStatePayload,
    TIRunContext,
    TISuccessStatePayload,
)
from airflow.api_fastapi.execution_api.datamodels.variable import VariablePostBody, VariableResponse
from airflow.api_fastapi.execution_api.datamodels.xcom import GetXcomFilterParams
from airflow.utils.state import IntermediateTIState
from airflow.utils.types import DagRunType


class AddDagProcessorJobEndpoints(VersionChange):
    """Add Dag processor lifecycle, inventory, shared-source publication, and requested-work endpoints."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        endpoint("/jobs", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/heartbeat", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/complete", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/parse-token", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/parse-results", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/bundles", ["GET"]).didnt_exist,
        endpoint("/jobs/{job_id}/bundles/{bundle_name:path}/inventory", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/requested-work/{kind}/claim", ["POST"]).didnt_exist,
        endpoint("/jobs/{job_id}/requested-work/{kind}/{work_id}/ack", ["POST"]).didnt_exist,
    )


class AddExecutionTimeoutToTIRunContext(VersionChange):
    """Add ``execution_timeout`` so the supervisor can enforce it."""

    description = __doc__
    instructions_to_migrate_to_previous_version = (
        schema(TIRunContext).field("execution_timeout").didnt_exist,
    )

    @convert_response_to_previous_version_for(TIRunContext)  # type: ignore[arg-type]
    def remove_execution_timeout_field(response: ResponseInfo) -> None:  # type: ignore[misc]
        """Strip ``execution_timeout`` from the run context for older clients."""
        response.body.pop("execution_timeout", None)


class AddExternalClearTargetField(VersionChange):
    """Add the ``external_clear_target`` field a task reports with its success, for cross-Dag clears."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TISuccessStatePayload).field("external_clear_target").didnt_exist,
    )


class MakeVariableValueNonNullable(VersionChange):
    """
    Make the Variable value non-nullable in reads and writes.

    A Variable read never returned null; a missing Variable is a 404. Setting a Variable to null
    stored the string ``"None"``. Older clients may still send null, which keeps doing that.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(VariableResponse).field("val").had(type=str | None),
        schema(VariablePostBody).field("value").had(type=str | None),
    )

    @convert_request_to_next_version_for(VariablePostBody)  # type: ignore[arg-type]
    def store_null_value_as_none_string(request: RequestInfo) -> None:
        """Keep the old behavior of storing ``str(None)`` when an older client sets null."""
        if "val" in request.body and request.body["val"] is None:
            request.body["val"] = "None"


class AddCallbackStateEndpoint(VersionChange):
    """Add the callback terminal-state endpoint."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        endpoint("/callbacks/{callback_id}/state", ["PATCH"]).didnt_exist,
    )


class ResolveOmittedXComMapIndexByTaskDefinition(VersionChangeWithSideEffects):
    """
    Resolve an omitted XCom ``map_index`` by the producing task's definition.

    A mapped task is now redirected to the slice endpoint, which lists the values
    of all its instances, except with ``include_prior_dates``. An unmapped task
    still reads map index -1, as do older clients.
    """

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(GetXcomFilterParams).field("map_index").had(type=int, default=-1),
    )


class ResolveCallbackTokenTeam(VersionChangeWithSideEffects):
    """
    Authorize a callback token as the team of the callback's Dag bundle in multi-team mode.

    The callback was previously treated as teamless: it could not access its own team's
    resources, and could write and delete global XComs. This is an authorization fix, so it
    is deliberately not gated on the client's requested API version.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = ()


def _downgrade_event_triggered_dag_run(dag_run: dict[str, Any]) -> None:
    dag_run.pop("triggering_events", None)
    # Older clients validate run_type against their own DagRunType enum, which has no
    # event_triggered member; a manual run is the closest thing they can represent.
    if dag_run.get("run_type") == DagRunType.EVENT_TRIGGERED.value:
        dag_run["run_type"] = DagRunType.MANUAL.value


class AddTriggeringEventsToDagRun(VersionChange):
    """Add ``triggering_events`` to the Dag run, and the ``event_triggered`` run type that carries them."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(DagRun).field("triggering_events").didnt_exist,
        enum(DagRunType).didnt_have("EVENT_TRIGGERED"),
    )

    @convert_response_to_previous_version_for(TIRunContext)  # type: ignore[arg-type]
    def downgrade_dag_run_in_run_context(response: ResponseInfo) -> None:
        """Strip ``triggering_events`` and the new run type from the nested ``dag_run`` for older clients."""
        dag_run = response.body.get("dag_run")
        if isinstance(dag_run, dict):
            _downgrade_event_triggered_dag_run(dag_run)

    @convert_response_to_previous_version_for(DagRun)  # type: ignore[arg-type]
    def downgrade_dag_run_response(response: ResponseInfo) -> None:
        """Strip the same fields from responses returning a DagRun directly."""
        if isinstance(response.body, dict):
            _downgrade_event_triggered_dag_run(response.body)

    # Schema-based converters are matched against the route's response model by identity, so a
    # route annotated ``DagRun | None`` never matches ``DagRun`` and has to be addressed by path.
    @convert_response_to_previous_version_for("/dag-runs/previous", ["GET"])  # type: ignore[arg-type]
    def downgrade_previous_dag_run_response(response: ResponseInfo) -> None:
        """Strip the same fields from the previous-run response, which may be null."""
        if isinstance(response.body, dict):
            _downgrade_event_triggered_dag_run(response.body)


class AddAwaitingEventStatePayload(VersionChange):
    """Add the awaiting_event task instance state transition payload (a task parked until an event arrives)."""

    description = __doc__

    instructions_to_migrate_to_previous_version = (
        schema(TIAwaitingEventStatePayload).field("state").didnt_exist,
        schema(TIAwaitingEventStatePayload).field("timeout").didnt_exist,
        schema(TIAwaitingEventStatePayload).field("next_method").didnt_exist,
        schema(TIAwaitingEventStatePayload).field("next_kwargs").didnt_exist,
        schema(TIAwaitingEventStatePayload).field("rendered_map_index").didnt_exist,
        schema(TIAwaitingEventStatePayload).field("subscription").didnt_exist,
        enum(IntermediateTIState).didnt_have("AWAITING_EVENT"),
    )
