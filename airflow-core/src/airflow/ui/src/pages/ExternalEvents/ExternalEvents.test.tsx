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
import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { createMemoryRouter, RouterProvider } from "react-router-dom";
import { beforeAll, describe, expect, it, vi } from "vitest";

import { TimezoneContext } from "src/context/timezone";
import { events, resolvedWait, triggeredRun } from "src/mocks/handlers/events";
import { server } from "src/mocks/server";
import { routerConfig } from "src/router";
import { preloadAppRoutes } from "src/utils/AppWrapper";

beforeAll(() => preloadAppRoutes(["/external_events"]));

const renderAt = (path: string) =>
  render(
    <ChakraProvider value={defaultSystem}>
      <QueryClientProvider
        client={new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })}
      >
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
const findEventLink = (id: number) => screen.findByRole("link", { name: String(id) }, { timeout: 5000 });

const getCell = (row: HTMLElement, header: string) => {
  const column = screen.getAllByRole("columnheader").findIndex((cell) => cell.textContent === header);

  return within(row).getAllByRole("cell")[column] as HTMLElement;
};

const recordEventRequests = () => {
  const requests: Array<Record<string, string>> = [];

  // Answered by the default handler, which filters on source, type and dedup key.
  server.use(
    http.get("/api/v2/events", ({ request }) => {
      requests.push(Object.fromEntries(new URL(request.url).searchParams));
    }),
  );

  return requests;
};

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("Events list", () => {
  it("shows what each event is, with its keys, its times and a link to its page", async () => {
    renderAt("/external_events");

    const eventLink = await findEventLink(1);
    const row = eventLink.closest("tr") as HTMLElement;

    expect(eventLink).toHaveAttribute("href", "/external_events/1");
    expect(getCell(row, "events.columns.source")).toHaveTextContent(/^github$/u);
    expect(getCell(row, "events.columns.type")).toHaveTextContent(/^pull_request\.labeled$/u);
    expect(getCell(row, "events.columns.keys")).toHaveTextContent(/repo:.*apache\/airflow/u);
    expect(getCell(row, "events.columns.receivedAt")).toHaveTextContent("2026-10-01 12:00:00");
    expect(getCell(row, "events.columns.occurredAt")).toHaveTextContent("2026-10-01 11:59:58");
  });

  it("links an event to the run it started and leaves the cell empty when it lists none", async () => {
    renderAt("/external_events");

    const startedRow = (await findEventLink(1)).closest("tr") as HTMLElement;
    const otherRow = screen.getByRole("link", { name: "2" }).closest("tr") as HTMLElement;
    const runs = getCell(startedRow, "events.columns.triggeredRuns");

    expect(within(runs).getByRole("link", { name: "deploy_preview" })).toHaveAttribute(
      "href",
      `/dags/deploy_preview/runs/${triggeredRun.run_id}`,
    );
    expect(within(runs).getByTestId("state-badge")).toBeInTheDocument();
    // The API leaves out runs of Dags the user cannot read, so no "0" or "none" is claimed.
    expect(getCell(otherRow, "events.columns.triggeredRuns")).toBeEmptyDOMElement();
  });

  it("keeps the runs of an event that started several behind their count", async () => {
    server.use(
      http.get("/api/v2/events", () =>
        HttpResponse.json({
          events: [
            {
              ...events[0],
              triggered_dagruns: [triggeredRun, { ...triggeredRun, dag_id: "notify_reviewers" }],
            },
          ],
          total_entries: 1,
        }),
      ),
    );
    renderAt("/external_events");

    const row = (await findEventLink(1)).closest("tr") as HTMLElement;
    const count = within(getCell(row, "events.columns.triggeredRuns")).getByRole("button");

    expect(count).toHaveTextContent(/^2 dagRun$/u);
    expect(screen.queryByRole("link", { name: "notify_reviewers" })).not.toBeInTheDocument();

    fireEvent.click(count);

    expect(await screen.findByRole("link", { name: "notify_reviewers" })).toHaveAttribute(
      "href",
      `/dags/notify_reviewers/runs/${triggeredRun.run_id}`,
    );
    expect(screen.getByRole("link", { name: "deploy_preview" })).toBeInTheDocument();
  });

  it("links an event to the task instance it resumed and leaves the cell empty when it lists none", async () => {
    renderAt("/external_events");

    const resumedRow = (await findEventLink(1)).closest("tr") as HTMLElement;
    const otherRow = screen.getByRole("link", { name: "2" }).closest("tr") as HTMLElement;
    const resumed = getCell(resumedRow, "events.columns.resumedTaskInstances");

    expect(
      within(resumed).getByRole("link", { name: "notify_reviewers / wait_for_label [2]" }),
    ).toHaveAttribute(
      "href",
      `/dags/notify_reviewers/runs/${resolvedWait.run_id}/tasks/wait_for_label/mapped/2`,
    );
    // The API leaves out task instances of Dags the user cannot read, so no "0" or "none" is claimed.
    expect(getCell(otherRow, "events.columns.resumedTaskInstances")).toBeEmptyDOMElement();
  });

  it("keeps the task instances of an event that resumed several behind their count", async () => {
    const regionId = "11111111-1111-4111-8111-111111111111";

    server.use(
      http.get("/api/v2/events", () =>
        HttpResponse.json({
          events: [
            {
              ...events[0],
              resolved_waits: [
                resolvedWait,
                // A task instance inside a task loop is found by its region.
                {
                  ...resolvedWait,
                  dag_id: "deploy_preview",
                  map_index: -1,
                  region_id: regionId,
                  region_index: 3,
                },
              ],
            },
          ],
          total_entries: 1,
        }),
      ),
    );
    renderAt("/external_events");

    const row = (await findEventLink(1)).closest("tr") as HTMLElement;
    const count = within(getCell(row, "events.columns.resumedTaskInstances")).getByRole("button");

    expect(count).toHaveTextContent(/^2 taskInstance$/u);
    expect(screen.queryByRole("link", { name: /wait_for_label/u })).not.toBeInTheDocument();

    fireEvent.click(count);

    expect(await screen.findByRole("link", { name: "deploy_preview / wait_for_label" })).toHaveAttribute(
      "href",
      `/dags/deploy_preview/runs/${resolvedWait.run_id}/tasks/wait_for_label?region_id=${regionId}&region_index=3`,
    );
    expect(screen.getByRole("link", { name: "notify_reviewers / wait_for_label [2]" })).toBeInTheDocument();
  });

  it("does not offer to sort by what an event did, which is no column of the events", async () => {
    renderAt("/external_events");

    await findEventLink(1);

    const sortable = screen
      .getAllByRole("columnheader")
      .filter((header) => within(header).queryByRole("button") !== null)
      .map((header) => header.textContent);

    expect(sortable).not.toContain("events.columns.resumedTaskInstances");
    expect(sortable).toContain("events.columns.source");
  });

  it("asks for a page of the newest events, with no filter until one is set", async () => {
    const pageSize = 50;
    const requests = recordEventRequests();

    server.use(http.get("/ui/config", () => HttpResponse.json({ fallback_page_limit: pageSize })));
    renderAt("/external_events");

    expect(await findEventLink(1)).toBeInTheDocument();
    expect(requests.at(-1)).toEqual({ limit: String(pageSize), offset: "0", order_by: "-received_at" });
  });

  it("sends the filters and the sort in the URL to the API and shows each filter as a pill", async () => {
    const requests = recordEventRequests();

    renderAt(
      "/external_events?sort=-id&event_source=github&external_event_type=pull_request.labeled" +
        "&dedup_key=delivery-1&received_at_gte=2026-10-01T00:00:00Z&received_at_lte=2026-10-02T00:00:00Z",
    );

    expect(await findEventLink(1)).toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "2" })).not.toBeInTheDocument();
    expect(requests.at(-1)).toEqual(
      expect.objectContaining({
        dedup_key: "delivery-1",
        order_by: "-id",
        received_at_gte: "2026-10-01T00:00:00Z",
        received_at_lte: "2026-10-02T00:00:00Z",
        source: "github",
        type: "pull_request.labeled",
      }),
    );
    expect(screen.getByTestId("event_source-pill")).toHaveTextContent("events.columns.source: github");
    expect(screen.getByTestId("external_event_type-pill")).toHaveTextContent(
      "events.columns.type: pull_request.labeled",
    );
    expect(screen.getByTestId("dedup_key-pill")).toHaveTextContent("events.columns.dedupKey: delivery-1");
    expect(screen.getByTestId("received_at_range-pill")).toHaveTextContent("events.columns.receivedAt");
  });

  it("leaves the space around a filter value out of the request", async () => {
    const requests = recordEventRequests();

    renderAt("/external_events?event_source=%20github%20");

    expect(await findEventLink(1)).toBeInTheDocument();
    expect(requests.at(-1)).toHaveProperty("source", "github");
  });

  it.each([
    ["external_event_type", "pull%20request"],
    ["event_source", "g%C3%AFthub"],
    ["dedup_key", "x".repeat(251)],
  ])("shows no events, and asks for none, when %s has a value that no event can have", async (key, value) => {
    const requests = recordEventRequests();

    renderAt(`/external_events?${key}=${value}`);

    expect(await screen.findByTestId(`${key}-pill`, undefined, { timeout: 5000 })).toBeInTheDocument();
    expect(await screen.findByText(/noItemsFound/u)).toBeInTheDocument();
    expect(screen.queryByTestId("error-alert")).not.toBeInTheDocument();
    expect(requests).toEqual([]);
  });

  it("stops sending both ends of the received-at range once its pill is removed", async () => {
    const requests = recordEventRequests();

    renderAt(
      "/external_events?event_source=github" +
        "&received_at_gte=2026-10-01T00:00:00Z&received_at_lte=2026-10-02T00:00:00Z",
    );
    fireEvent.click(await screen.findByTestId("received_at_range-pill-remove", undefined, { timeout: 5000 }));

    await waitFor(() => expect(requests.at(-1)).not.toHaveProperty("received_at_gte"), { timeout: 5000 });
    expect(requests.at(-1)).not.toHaveProperty("received_at_lte");
    expect(requests.at(-1)).toHaveProperty("source", "github");
  });

  it("is listed in the Browse menu of a user who may see events, and highlights it", async () => {
    server.use(
      http.get("/ui/auth/menus", () =>
        HttpResponse.json({ authorized_menu_items: ["Events"], extra_menu_items: [] }),
      ),
    );
    renderAt("/external_events");

    const browse = await screen.findByRole("button", { name: "nav.browse" }, { timeout: 5000 });

    expect(browse).toHaveAttribute("aria-current", "page");

    fireEvent.click(browse);

    expect(await screen.findByRole("menuitem", { name: "browse.events" })).toHaveAttribute(
      "href",
      "/external_events",
    );
  });

  it("shows the error of a user who may not read events", async () => {
    server.use(http.get("/api/v2/events", () => HttpResponse.json({ detail: "Forbidden" }, { status: 403 })));
    renderAt("/external_events");

    expect(await screen.findByTestId("error-alert", undefined, { timeout: 5000 })).toHaveTextContent(
      "Forbidden",
    );
  });
});
