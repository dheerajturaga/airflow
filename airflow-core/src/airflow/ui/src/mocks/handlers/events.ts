/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
import { http, HttpResponse, type HttpHandler } from "msw";

import { $CreateEventBody } from "openapi/requests/schemas.gen";
import type {
  DagRunEventReference,
  EventResponse,
  EventSubscriptionResponse,
  EventSummaryResponse,
  EventWaitResponse,
  TaskInstanceEventWaitReference,
} from "openapi/requests/types.gen";

export const triggeredRun: DagRunEventReference = {
  dag_id: "deploy_preview",
  end_date: null,
  logical_date: null,
  run_after: "2026-10-01T12:00:00Z",
  run_id: "event_triggered__2026-10-01T12:00:00+00:00_a1b2c3d4",
  start_date: "2026-10-01T12:00:05Z",
  state: "running",
};

// A mapped task instance of another Dag that waited for the event the run above was started by.
export const resolvedWait: TaskInstanceEventWaitReference = {
  dag_id: "notify_reviewers",
  map_index: 2,
  resolved_at: "2026-10-01T12:00:07Z",
  run_id: "manual__2026-10-01T11:00:00+00:00",
  task_id: "wait_for_label",
};

// What the unmapped task instance `wait_for_label` of a run waits for while it is in `awaiting_event`.
export const eventWait: EventWaitResponse = {
  created_at: "2026-10-01T11:00:10Z",
  dag_id: "notify_reviewers",
  dag_run_id: "run_1",
  event_id: null,
  map_index: -1,
  match: { label: "preview", repo: "apache/airflow" },
  match_after: "2026-10-01T11:00:00Z",
  resolved_at: null,
  source: "github",
  task_id: "wait_for_label",
  timeout_at: "2026-10-01T13:00:10Z",
  type: "pull_request.labeled",
  waiting: true,
};

// One event that started a run and resumed a task, and one with nothing the user can read.
export const events: Array<EventResponse> = [
  {
    dedup_key: "delivery-1",
    id: 1,
    keys: { label: "preview", repo: "apache/airflow" },
    occurred_at: "2026-10-01T11:59:58Z",
    payload: { pull_request: { number: 42 } },
    received_at: "2026-10-01T12:00:00Z",
    resolved_waits: [resolvedWait],
    source: "github",
    triggered_dagruns: [triggeredRun],
    type: "pull_request.labeled",
  },
  {
    dedup_key: "run-77",
    id: 2,
    keys: {},
    occurred_at: null,
    payload: {},
    received_at: "2026-10-01T12:30:00Z",
    resolved_waits: [],
    source: "dbt_cloud",
    triggered_dagruns: [],
    type: "job.finished",
  },
];

export const eventSubscriptions: Array<EventSubscriptionResponse> = [
  {
    conf: { pr_number: "pull_request.number" },
    created_at: "2026-10-01T00:00:00Z",
    dag_id: "deploy_preview",
    id: 1,
    kind: "schedule",
    match: { label: "preview", repo: "apache/airflow" },
    source: "github",
    task_id: null,
    type: "pull_request.labeled",
  },
  {
    conf: {},
    created_at: "2026-10-01T00:00:00Z",
    dag_id: "deploy_preview",
    id: 2,
    kind: "schedule",
    match: {},
    source: "github",
    task_id: null,
    type: "pull_request.reopened",
  },
];

const eventIdentifier = new RegExp($CreateEventBody.properties.source.pattern, "u");

// The list leaves out the payload of its events.
export const toEventSummary = ({ payload: _payload, ...summary }: EventResponse): EventSummaryResponse =>
  summary;

export const handlers: Array<HttpHandler> = [
  http.get("/api/v2/events", ({ request }) => {
    const params = new URL(request.url).searchParams;
    const source = params.get("source");
    const type = params.get("type");
    const dedupKey = params.get("dedup_key");

    // As the API does for a filter value that no event can have.
    if ([source, type, dedupKey].some((value) => value !== null && !eventIdentifier.test(value))) {
      return HttpResponse.json({ detail: "String should match the identifier pattern" }, { status: 422 });
    }

    const rows = events
      .filter(
        (event) =>
          (source === null || event.source === source) &&
          (type === null || event.type === type) &&
          (dedupKey === null || event.dedup_key === dedupKey),
      )
      .map(toEventSummary);

    return HttpResponse.json({ events: rows, total_entries: rows.length });
  }),
  http.get("/api/v2/events/:eventId", ({ params }) => {
    const event = events.find(({ id }) => String(id) === params.eventId);

    return event === undefined
      ? HttpResponse.json({ detail: "Not Found" }, { status: 404 })
      : HttpResponse.json(event);
  }),
  http.get("/api/v2/dags/:dagId/eventSubscriptions", ({ params, request }) => {
    const kind = new URL(request.url).searchParams.get("kind");
    const rows = eventSubscriptions.filter(
      (subscription) => subscription.dag_id === params.dagId && (kind === null || subscription.kind === kind),
    );

    return HttpResponse.json({ event_subscriptions: rows, total_entries: rows.length });
  }),
  http.get("/api/v2/dags/:dagId/dagRuns/:dagRunId/eventWaits", ({ request }) => {
    // A task instance that never waited is not listed, as in the API.
    const rows = new URL(request.url).searchParams.get("task_id") === eventWait.task_id ? [eventWait] : [];

    return HttpResponse.json({ event_waits: rows, total_entries: rows.length });
  }),
  http.get("/api/v2/dags/:dagId/dagRuns/:dagRunId/triggeringEvents", ({ params }) => {
    const rows = events.filter((event) =>
      event.triggered_dagruns.some((run) => run.dag_id === params.dagId && run.run_id === params.dagRunId),
    );

    return HttpResponse.json({ events: rows, total_entries: rows.length });
  }),
];
