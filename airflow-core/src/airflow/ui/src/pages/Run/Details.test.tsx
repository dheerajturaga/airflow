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
import "@testing-library/jest-dom/vitest";
import { render, screen, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import { DagRunService } from "openapi/requests/services.gen";
import type { DAGRunResponse } from "openapi/requests/types.gen";

import { TimezoneProvider } from "src/context/timezone";
import { triggeredRun } from "src/mocks/handlers/events";
import { server } from "src/mocks/server";
import { BaseWrapper } from "src/utils/Wrapper";

import { Details } from "./Details";

const eventTriggeredRun = {
  bundle_version: null,
  conf: null,
  dag_display_name: triggeredRun.dag_id,
  dag_id: triggeredRun.dag_id,
  dag_run_id: triggeredRun.run_id,
  dag_versions: [],
  data_interval_end: null,
  data_interval_start: null,
  duration: null,
  end_date: null,
  last_scheduling_decision: null,
  logical_date: null,
  note: null,
  partition_date: null,
  partition_key: null,
  queued_at: null,
  run_after: triggeredRun.run_after,
  run_type: "event_triggered",
  start_date: null,
  state: "success",
  triggered_by: "event",
  triggering_user_name: null,
} satisfies Partial<DAGRunResponse>;

const renderDetailsOf = (dagRun: Partial<DAGRunResponse>) => {
  server.use(
    http.get("/api/v2/dags/:dagId/dagRuns/:dagRunId", () => HttpResponse.json(dagRun)),
    http.get("/ui/dags/:dagId/dagRuns/:dagRunId/stats", () => HttpResponse.json({ duration: null })),
  );

  return render(
    <BaseWrapper>
      <MemoryRouter initialEntries={[`/dags/${dagRun.dag_id}/runs/${dagRun.dag_run_id}/details`]}>
        <TimezoneProvider>
          <Routes>
            <Route element={<Details />} path="/dags/:dagId/runs/:runId/details" />
          </Routes>
        </TimezoneProvider>
      </MemoryRouter>
    </BaseWrapper>,
  );
};

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("Run details", () => {
  it("links a run that an event started to that event", async () => {
    renderDetailsOf(eventTriggeredRun);

    const row = await screen.findByRole("row", { name: /dagRun\.triggeringEvent/u }, { timeout: 5000 });

    expect(within(row).getByRole("link", { name: "github / pull_request.labeled" })).toHaveAttribute(
      "href",
      "/external_events/1",
    );
  });

  it("has no triggering event row, and asks for none, for a run that no event started", async () => {
    const getTriggeringEvents = vi.spyOn(DagRunService, "getTriggeringEvents");

    renderDetailsOf({ ...eventTriggeredRun, run_type: "manual", triggered_by: "ui" });

    expect(
      await screen.findByRole("row", { name: /dagRun\.triggeredBy\s*ui/u }, { timeout: 5000 }),
    ).toBeInTheDocument();
    expect(screen.queryByRole("row", { name: /dagRun\.triggeringEvent/u })).not.toBeInTheDocument();
    expect(getTriggeringEvents).not.toHaveBeenCalled();
  });
});
