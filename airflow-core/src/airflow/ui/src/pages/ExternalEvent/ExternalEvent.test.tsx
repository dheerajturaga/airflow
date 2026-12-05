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
import { ChakraProvider, defaultSystem } from "@chakra-ui/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { createMemoryRouter, RouterProvider } from "react-router-dom";
import { beforeAll, describe, expect, it, vi } from "vitest";

import type { EventResponse } from "openapi/requests/types.gen";

import { TimezoneContext } from "src/context/timezone";
import { events, resolvedWait, toEventSummary, triggeredRun } from "src/mocks/handlers/events";
import { server } from "src/mocks/server";
import { routerConfig } from "src/router";
import { preloadAppRoutes } from "src/utils/AppWrapper";

vi.mock("src/components/MonacoEditor", () => ({
  default: ({ value }: { readonly value?: string }) => <div data-testid="monaco-editor">{value}</div>,
}));

beforeAll(() => preloadAppRoutes(["/external_events/1"]));

const renderAt = (path: string) =>
  render(
    <ChakraProvider value={defaultSystem}>
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        {/* Times render in UTC, whatever the timezone of the machine running the tests. */}
        <TimezoneContext.Provider value={{ selectedTimezone: "UTC", setSelectedTimezone: vi.fn() }}>
          <RouterProvider
            router={createMemoryRouter(
              routerConfig.map((route) => ({ ...route, loader: undefined })),
              { initialEntries: [path] },
            )}
          />
        </TimezoneContext.Provider>
      </QueryClientProvider>
    </ChakraProvider>,
  );

// The first render loads the lazy page modules; under a full parallel run that takes over a second.
const FIRST_RENDER = { timeout: 5000 };

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("Event details", () => {
  it("names an event by its id and shows where it came from, its keys and its payload", async () => {
    renderAt("/external_events/1");

    expect(await screen.findByRole("heading", { name: "1" }, FIRST_RENDER)).toBeInTheDocument();
    expect(screen.getAllByTestId("stat").map((stat) => stat.textContent)).toEqual([
      "events.columns.sourcegithub",
      "events.columns.typepull_request.labeled",
      "events.columns.receivedAt2026-10-01 12:00:00",
      "events.columns.dedupKeydelivery-1",
    ]);
    expect(
      screen.getByRole("row", { name: /events\.columns\.occurredAt\s*2026-10-01 11:59:58/u }),
    ).toBeInTheDocument();
    expect(screen.getByRole("row", { name: /events\.columns\.keys/u })).toHaveTextContent(
      '"repo": "apache/airflow"',
    );
    expect(screen.getByRole("row", { name: /events\.columns\.payload/u })).toHaveTextContent('"number": 42');
  });

  it("lists the runs the event started, each linked to its Dag and to the run", async () => {
    renderAt("/external_events/1");

    const runs = await screen.findByTestId("event-triggered-runs", undefined, FIRST_RENDER);

    expect(within(runs).getByRole("link", { name: "deploy_preview" })).toHaveAttribute(
      "href",
      "/dags/deploy_preview",
    );
    expect(within(runs).getByRole("link", { name: triggeredRun.run_id })).toHaveAttribute(
      "href",
      `/dags/deploy_preview/runs/${triggeredRun.run_id}`,
    );
    expect(within(runs).getByTestId("state-badge")).toHaveTextContent("states.running");
    expect(within(runs).getByRole("row", { name: /deploy_preview/u })).toHaveTextContent(
      /2026-10-01 12:00:00.*2026-10-01 12:00:05/u,
    );
  });

  it("fetches the event, with its payload, once and keeps its runs current from the events list", async () => {
    const [event] = events as [EventResponse, ...Array<EventResponse>];
    const listRequests: Array<Record<string, string>> = [];
    let eventRequests = 0;

    server.use(
      http.get("/ui/config", () => HttpResponse.json({ auto_refresh_interval: 0.05 })),
      http.get("/api/v2/events/:eventId", () => {
        eventRequests += 1;
      }),
      http.get("/api/v2/events", ({ request }) => {
        listRequests.push(Object.fromEntries(new URL(request.url).searchParams));

        return HttpResponse.json({
          events: [{ ...toEventSummary(event), triggered_dagruns: [{ ...triggeredRun, state: "success" }] }],
          total_entries: 1,
        });
      }),
    );
    renderAt("/external_events/1");

    const runs = await screen.findByTestId("event-triggered-runs", undefined, FIRST_RENDER);

    await waitFor(() => expect(within(runs).getByTestId("state-badge")).toHaveTextContent("states.success"));
    await waitFor(() => expect(listRequests.length).toBeGreaterThan(2));
    expect(listRequests.at(-1)).toEqual({ dedup_key: "delivery-1", limit: "1", source: "github" });
    expect(eventRequests).toBe(1);
  });

  it("says that the event no longer exists once the events list stops returning it", async () => {
    const [event] = events as [EventResponse, ...Array<EventResponse>];
    let listRequests = 0;

    server.use(
      http.get("/ui/config", () => HttpResponse.json({ auto_refresh_interval: 0.05 })),
      http.get("/api/v2/events", () => {
        listRequests += 1;

        return listRequests === 1
          ? HttpResponse.json({ events: [toEventSummary(event)], total_entries: 1 })
          : // Another event took over the source and dedup key of the deleted one.
            HttpResponse.json({ events: [{ ...toEventSummary(event), id: 3 }], total_entries: 1 });
      }),
    );
    renderAt("/external_events/1");

    expect(await screen.findByTestId("event-triggered-runs", undefined, FIRST_RENDER)).toBeInTheDocument();
    expect(await screen.findByText("events.notFound.title")).toBeInTheDocument();
    expect(screen.queryByTestId("event-triggered-runs")).not.toBeInTheDocument();
    expect(screen.queryByTestId("error-alert")).not.toBeInTheDocument();
  });

  it("shows the error that stopped it from keeping the runs current", async () => {
    server.use(
      http.get("/api/v2/events", () => HttpResponse.json({ detail: "Database is gone" }, { status: 500 })),
    );
    renderAt("/external_events/1");

    expect(await screen.findByTestId("error-alert", undefined, FIRST_RENDER)).toHaveTextContent(
      "Database is gone",
    );
    expect(screen.getByTestId("event-triggered-runs")).toBeInTheDocument();
  });

  it("says that only runs of readable Dags are listed, without a table when it has none to list", async () => {
    renderAt("/external_events/2");

    expect(await screen.findByText("events.triggeredRunsNote", undefined, FIRST_RENDER)).toBeInTheDocument();
    expect(screen.queryByTestId("event-triggered-runs")).not.toBeInTheDocument();
  });

  it("lists the task instances the event resumed, each linked to its Dag, run and task instance", async () => {
    renderAt("/external_events/1");

    const waits = await screen.findByTestId("event-resolved-waits", undefined, FIRST_RENDER);
    const run = `/dags/notify_reviewers/runs/${resolvedWait.run_id}`;

    expect(within(waits).getByRole("link", { name: "notify_reviewers" })).toHaveAttribute(
      "href",
      "/dags/notify_reviewers",
    );
    expect(within(waits).getByRole("link", { name: resolvedWait.run_id })).toHaveAttribute("href", run);
    expect(within(waits).getByRole("link", { name: "wait_for_label" })).toHaveAttribute(
      "href",
      `${run}/tasks/wait_for_label/mapped/2`,
    );
    expect(within(waits).getByRole("row", { name: /wait_for_label/u })).toHaveTextContent(
      /wait_for_label\s*2\s*2026-10-01 12:00:07/u,
    );
  });

  it("adds a task instance the event resumes after the page loaded", async () => {
    const [, event] = events as [EventResponse, EventResponse];

    server.use(
      http.get("/api/v2/events", () =>
        HttpResponse.json({
          events: [{ ...toEventSummary(event), resolved_waits: [{ ...resolvedWait, map_index: -1 }] }],
          total_entries: 1,
        }),
      ),
    );
    renderAt("/external_events/2");

    const waits = await screen.findByTestId("event-resolved-waits", undefined, FIRST_RENDER);

    // A task instance that is not mapped has no map index to show or to link to.
    expect(within(waits).getByRole("link", { name: "wait_for_label" })).toHaveAttribute(
      "href",
      `/dags/notify_reviewers/runs/${resolvedWait.run_id}/tasks/wait_for_label`,
    );
    expect(within(waits).getByRole("row", { name: /wait_for_label/u })).toHaveTextContent(
      /wait_for_label\s*2026-10-01 12:00:07/u,
    );
  });

  it("links a task instance inside a task loop with its region, and lists each iteration", async () => {
    const [, event] = events as [EventResponse, EventResponse];
    const regionId = "11111111-1111-4111-8111-111111111111";
    // Two iterations of one loop, resumed by the event at the same moment.
    const iterations = [0, 1].map((iteration) => ({
      ...resolvedWait,
      map_index: -1,
      region_id: regionId,
      region_index: iteration,
    }));

    server.use(
      http.get("/api/v2/events", () =>
        HttpResponse.json({
          events: [{ ...toEventSummary(event), resolved_waits: iterations }],
          total_entries: 1,
        }),
      ),
    );
    renderAt("/external_events/2");

    const waits = await screen.findByTestId("event-resolved-waits", undefined, FIRST_RENDER);
    const taskInstance = `/dags/notify_reviewers/runs/${resolvedWait.run_id}/tasks/wait_for_label`;

    expect(
      within(waits)
        .getAllByRole("link", { name: "wait_for_label" })
        .map((link) => link.getAttribute("href")),
    ).toEqual([
      `${taskInstance}?region_id=${regionId}&region_index=0`,
      `${taskInstance}?region_id=${regionId}&region_index=1`,
    ]);
  });

  it("says that only task instances of readable Dags are listed, without a table when it has none", async () => {
    renderAt("/external_events/2");

    expect(await screen.findByText("events.resolvedWaitsNote", undefined, FIRST_RENDER)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "events.resolvedWaits" })).toBeInTheDocument();
    expect(screen.queryByTestId("event-resolved-waits")).not.toBeInTheDocument();
  });

  it("leads back to the Events list from a breadcrumb", async () => {
    renderAt("/external_events/1");

    const breadcrumb = await screen.findByTestId("event-breadcrumb", undefined, FIRST_RENDER);

    expect(within(breadcrumb).getByRole("link", { name: /browse\.events/u })).toHaveAttribute(
      "href",
      "/external_events",
    );
    expect(within(breadcrumb).getByText("1").closest("[aria-current='page']")).not.toBeNull();
  });

  it("explains that an event it cannot find has most likely expired", async () => {
    renderAt("/external_events/99");

    expect(await screen.findByText("events.notFound.title", undefined, FIRST_RENDER)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "events.notFound.backToList" })).toHaveAttribute(
      "href",
      "/external_events",
    );
    expect(screen.queryByTestId("error-alert")).not.toBeInTheDocument();
  });

  it("shows any other error as the API reports it", async () => {
    server.use(
      http.get("/api/v2/events/:eventId", () => HttpResponse.json({ detail: "Forbidden" }, { status: 403 })),
    );
    renderAt("/external_events/1");

    expect(await screen.findByTestId("error-alert", undefined, FIRST_RENDER)).toHaveTextContent("Forbidden");
    expect(screen.queryByText("events.notFound.title")).not.toBeInTheDocument();
  });
});
