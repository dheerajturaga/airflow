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
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";

import type { EventWaitResponse, TaskInstanceResponse } from "openapi/requests/types.gen";

import { TimezoneContext } from "src/context/timezone";
import { eventWait } from "src/mocks/handlers/events";
import { server } from "src/mocks/server";

import { EventWaitInfo } from "./EventWaitInfo";

vi.mock("src/components/MonacoEditor", () => ({
  default: ({ value }: { readonly value?: string }) => <div data-testid="monaco-editor">{value}</div>,
}));

const WAITS_PATH = "/api/v2/dags/:dagId/dagRuns/:dagRunId/eventWaits";

const waitingTaskInstance = {
  dag_id: "notify_reviewers",
  dag_run_id: "run_1",
  id: "attempt-1",
  map_index: -1,
  state: "awaiting_event",
  task_id: "wait_for_label",
} as TaskInstanceResponse;

const finishedTaskInstance = { ...waitingTaskInstance, state: "success" } as TaskInstanceResponse;

const resolvedWait: EventWaitResponse = {
  ...eventWait,
  event_id: 1,
  resolved_at: "2026-10-01T12:00:07Z",
  timeout_at: null,
  waiting: false,
};

// Neither waiting nor resolved, as after a timeout.
const endedWait: EventWaitResponse = { ...eventWait, timeout_at: null, waiting: false };

// Answers each request with the next wait (or with none, for `undefined`), and every later one with
// the last. Returns what was asked: the path and the query parameters.
const serveWaits = (...waits: Array<EventWaitResponse | undefined>) => {
  const requests: Array<{ path: string; query: Record<string, string> }> = [];

  server.use(
    http.get(WAITS_PATH, ({ request }) => {
      const { pathname, searchParams } = new URL(request.url);

      requests.push({ path: pathname, query: Object.fromEntries(searchParams) });

      const wait = waits[Math.min(requests.length, waits.length) - 1];
      const rows = wait === undefined ? [] : [wait];

      return HttpResponse.json({ event_waits: rows, total_entries: rows.length });
    }),
  );

  return requests;
};

// One query client for the life of a test, so that a rerender keeps what was read before it. It
// trusts its cache for five minutes, as the client of the app does.
const renderPanel = (taskInstance: TaskInstanceResponse, refetchInterval: number | false = false) => {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: 5 * 60 * 1000 } },
  });
  const panel = (current: TaskInstanceResponse) => (
    <ChakraProvider value={defaultSystem}>
      <QueryClientProvider client={queryClient}>
        {/* Times render in UTC, whatever the timezone of the machine running the tests. */}
        <TimezoneContext.Provider value={{ selectedTimezone: "UTC", setSelectedTimezone: vi.fn() }}>
          <MemoryRouter>
            <EventWaitInfo refetchInterval={refetchInterval} taskInstance={current} />
          </MemoryRouter>
        </TimezoneContext.Provider>
      </QueryClientProvider>
    </ChakraProvider>
  );
  const { rerender, unmount } = render(panel(taskInstance));

  return {
    queryClient,
    reopen: () => {
      unmount();
      render(panel(taskInstance));
    },
    update: (next: TaskInstanceResponse) => rerender(panel(next)),
  };
};

const row = (label: string) => screen.queryByRole("row", { name: new RegExp(label, "u") });

// Long enough for several refetches at the interval of 20 ms the polling tests use.
const waitForSeveralIntervals = () =>
  new Promise((resolve) => {
    setTimeout(resolve, 150);
  });

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("EventWaitInfo", () => {
  it("shows what a waiting task instance waits for, since when and until when", async () => {
    const requests = serveWaits(eventWait);

    renderPanel(waitingTaskInstance);

    const panel = await screen.findByTestId("event-wait-info");

    expect(within(panel).getByRole("heading", { name: "taskInstance.eventWait.title" })).toBeInTheDocument();
    expect(row("events\\.columns\\.source")).toHaveTextContent("github");
    expect(row("events\\.columns\\.type")).toHaveTextContent("pull_request.labeled");
    expect(row("taskInstance\\.eventWait\\.match\\b")).toHaveTextContent('"repo": "apache/airflow"');
    expect(row("taskInstance\\.eventWait\\.waitingSince")).toHaveTextContent("2026-10-01 11:00:10");
    expect(row("taskInstance\\.eventWait\\.matchAfter")).toHaveTextContent("2026-10-01 11:00:00");
    expect(row("taskInstance\\.eventWait\\.timeoutAt")).toHaveTextContent("2026-10-01 13:00:10");
    expect(row("taskInstance\\.eventWait\\.resolvedAt")).not.toBeInTheDocument();
    expect(within(panel).queryByRole("link")).not.toBeInTheDocument();
    // The wait of exactly this task instance, asked from the collection.
    expect(requests).toEqual([
      {
        path: "/api/v2/dags/notify_reviewers/dagRuns/run_1/eventWaits",
        query: { map_index: "-1", task_id: "wait_for_label" },
      },
    ]);
  });

  it("says that a wait without a deadline has no timeout", async () => {
    serveWaits({ ...eventWait, timeout_at: null });

    renderPanel(waitingTaskInstance);

    await screen.findByTestId("event-wait-info");

    expect(row("taskInstance\\.eventWait\\.timeoutAt")).toHaveTextContent("taskInstance.eventWait.noTimeout");
  });

  it("shows the wait of a finished task instance and the event that resumed it on a fresh page", async () => {
    const requests = serveWaits(resolvedWait);

    renderPanel(finishedTaskInstance);

    expect(await screen.findByRole("link", { name: "1" })).toHaveAttribute("href", "/external_events/1");
    expect(row("events\\.columns\\.source")).toHaveTextContent("github");
    expect(row("taskInstance\\.eventWait\\.resolvedAt")).toHaveTextContent("2026-10-01 12:00:07");
    expect(row("taskInstance\\.eventWait\\.timeoutAt")).not.toBeInTheDocument();
    expect(requests).toHaveLength(1);
  });

  it("shows when a wait was resolved without a link once the event is deleted", async () => {
    serveWaits({ ...resolvedWait, event_id: null });

    renderPanel(finishedTaskInstance);

    await screen.findByTestId("event-wait-info");

    expect(row("taskInstance\\.eventWait\\.resolvedAt")).toHaveTextContent("2026-10-01 12:00:07");
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
  });

  it("says that a wait which is over and was not resolved ended without an event", async () => {
    serveWaits(endedWait);

    renderPanel({ ...waitingTaskInstance, state: "failed" });

    await screen.findByTestId("event-wait-info");

    expect(row("taskInstance\\.eventWait\\.resolvedAt")).toHaveTextContent(
      "taskInstance.eventWait.endedWithoutEvent",
    );
    expect(row("taskInstance\\.eventWait\\.timeoutAt")).not.toBeInTheDocument();
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
  });

  it.each(["running", "success", null] as const)(
    "shows no panel for a %s task instance that has not waited",
    async (state) => {
      const requests = serveWaits(undefined);

      const { queryClient } = renderPanel({ ...waitingTaskInstance, state });

      await waitFor(() => expect(requests).toHaveLength(1));
      await waitFor(() => expect(queryClient.isFetching()).toBe(0));
      expect(screen.queryByTestId("event-wait-info")).not.toBeInTheDocument();
    },
  );

  it("asks for a task instance inside a task loop by its region", async () => {
    const requests = serveWaits(eventWait);

    renderPanel({
      ...waitingTaskInstance,
      region_id: "11111111-1111-4111-8111-111111111111",
      region_index: 3,
    });

    await screen.findByTestId("event-wait-info");

    expect(requests.map(({ query }) => query)).toEqual([
      {
        map_index: "-1",
        region_id: "11111111-1111-4111-8111-111111111111",
        region_index: "3",
        task_id: "wait_for_label",
      },
    ]);
  });

  it("does not show the wait of the previous attempt while it asks for that of the next one", async () => {
    const requests = serveWaits(resolvedWait, undefined);

    const { queryClient, update } = renderPanel(finishedTaskInstance);

    await screen.findByTestId("event-wait-info");
    update({ ...finishedTaskInstance, id: "attempt-2", state: "scheduled" });

    expect(screen.queryByTestId("event-wait-info")).not.toBeInTheDocument();
    await waitFor(() => expect(requests).toHaveLength(2));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    expect(screen.queryByTestId("event-wait-info")).not.toBeInTheDocument();
  });

  it("keeps the wait of a pending task instance current, as when it waits a second time", async () => {
    serveWaits(resolvedWait, {
      ...eventWait,
      created_at: "2026-10-01T12:05:00Z",
      match_after: "2026-10-01T12:00:00Z",
    });

    renderPanel({ ...waitingTaskInstance, state: "running" }, 20);

    await waitFor(() =>
      expect(row("taskInstance\\.eventWait\\.waitingSince")).toHaveTextContent("2026-10-01 12:05:00"),
    );
    expect(row("taskInstance\\.eventWait\\.timeoutAt")).toHaveTextContent("2026-10-01 13:00:10");
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
  });

  it("reads the wait again when the page is opened again, whatever the cache holds", async () => {
    const requests = serveWaits(eventWait, resolvedWait);

    const { reopen } = renderPanel(waitingTaskInstance);

    await screen.findByTestId("event-wait-info");
    reopen();

    expect(await screen.findByRole("link", { name: "1" })).toBeInTheDocument();
    expect(requests).toHaveLength(2);
  });

  it("reads the wait of a finished task instance once", async () => {
    const requests = serveWaits(resolvedWait);

    renderPanel(finishedTaskInstance, 20);

    await screen.findByTestId("event-wait-info");
    await waitForSeveralIntervals();

    expect(requests).toHaveLength(1);
  });

  it("reads a wait that still says waiting for a finished task instance until it says how it ended", async () => {
    const requests = serveWaits(eventWait, endedWait);

    renderPanel(finishedTaskInstance, 20);

    await waitFor(() =>
      expect(row("taskInstance\\.eventWait\\.resolvedAt")).toHaveTextContent(
        "taskInstance.eventWait.endedWithoutEvent",
      ),
    );
    await waitForSeveralIntervals();

    expect(requests).toHaveLength(2);
  });

  it("shows no panel to a user who may not read events, and does not ask again", async () => {
    const requests: Array<string> = [];

    server.use(
      http.get(WAITS_PATH, ({ request }) => {
        requests.push(request.url);

        return HttpResponse.json({ detail: "Forbidden" }, { status: 403 });
      }),
    );

    renderPanel(waitingTaskInstance, 20);

    await waitFor(() => expect(requests).toHaveLength(1));
    await waitForSeveralIntervals();

    expect(requests).toHaveLength(1);
    expect(screen.queryByTestId("event-wait-info")).not.toBeInTheDocument();
  });
});
