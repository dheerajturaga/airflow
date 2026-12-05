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
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it, vi } from "vitest";

import { eventSubscriptions } from "src/mocks/handlers/events";
import { server } from "src/mocks/server";
import { BaseWrapper } from "src/utils/Wrapper";

import { Schedule } from "./Schedule";

vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    i18n: { language: "en" },
    // eslint-disable-next-line id-length
    t: (key: string, options?: { count?: number }) =>
      options?.count === undefined ? key : `${key}:${options.count}`,
  }),
}));

describe("Schedule", () => {
  it("renders the timetable description tooltip outside the cell, so the cell's nowrap does not apply", async () => {
    vi.useFakeTimers();

    try {
      const { container } = render(
        <Schedule
          assetExpression={undefined}
          dagId="my_dag"
          timetableDescription="At 09:00, Monday through Friday"
          timetablePartitioned={false}
          timetableSummary="0 9 * * 1-5"
        />,
        { wrapper: BaseWrapper },
      );
      const trigger = screen.getByText("0 9 * * 1-5");

      await act(async () => {
        fireEvent.focus(trigger);
        fireEvent.pointerEnter(trigger);
        await vi.advanceTimersByTimeAsync(500);
      });

      const tooltip = screen.getByRole("tooltip");

      expect(tooltip).toHaveTextContent("At 09:00, Monday through Friday");
      expect(container).not.toContainElement(tooltip);
    } finally {
      vi.useRealTimers();
    }
  });

  it("lists the subscriptions an event-scheduled Dag runs on in its tooltip, fetched once it opens", async () => {
    const requests: Array<{ dagId: string; kind: string | null }> = [];
    const subscriptions = [
      // Not part of the schedule: a task of the same Dag waiting for another event.
      { ...eventSubscriptions[0], id: 0, kind: "wait", task_id: "wait", type: "check_suite.completed" },
      ...eventSubscriptions,
    ];

    server.use(
      http.get("/api/v2/dags/:dagId/eventSubscriptions", ({ params, request }) => {
        const kind = new URL(request.url).searchParams.get("kind");
        // As the API answers: without the filter, the subscriptions of every kind.
        const rows = kind === "schedule" ? eventSubscriptions : subscriptions;

        requests.push({ dagId: String(params.dagId), kind });

        return HttpResponse.json({ event_subscriptions: rows, total_entries: rows.length });
      }),
    );
    render(
      <Schedule
        assetExpression={undefined}
        dagId="deploy_preview"
        timetableDescription="Triggered by events"
        timetablePartitioned={false}
        timetableSummary="Event"
      />,
      { wrapper: BaseWrapper },
    );
    const trigger = screen.getByText("Event");

    expect(requests).toEqual([]);

    fireEvent.focus(trigger);
    fireEvent.pointerEnter(trigger);

    const tooltip = await screen.findByRole("tooltip", undefined, { timeout: 5000 });

    expect(tooltip).toHaveTextContent("Triggered by events");
    await waitFor(
      () =>
        expect(tooltip).toHaveTextContent(
          "github / pull_request.labeled (label=preview, repo=apache/airflow)",
        ),
      { timeout: 5000 },
    );
    expect(tooltip).toHaveTextContent("github / pull_request.reopened");
    expect(tooltip).not.toHaveTextContent("check_suite.completed");
    expect(tooltip).not.toHaveTextContent("limitedList");
    // The API filters: the wait subscriptions of a Dag with many waiting tasks could fill the first page.
    expect(requests).toEqual([{ dagId: "deploy_preview", kind: "schedule" }]);
  });

  it("says how many subscriptions the tooltip leaves out when the Dag has more than one page of them", async () => {
    server.use(
      http.get("/api/v2/dags/:dagId/eventSubscriptions", () =>
        HttpResponse.json({ event_subscriptions: eventSubscriptions, total_entries: 60 }),
      ),
    );
    render(
      <Schedule
        assetExpression={undefined}
        dagId="deploy_preview"
        timetableDescription="Triggered by events"
        timetablePartitioned={false}
        timetableSummary="Event"
      />,
      { wrapper: BaseWrapper },
    );
    const trigger = screen.getByText("Event");

    fireEvent.focus(trigger);
    fireEvent.pointerEnter(trigger);

    const tooltip = await screen.findByRole("tooltip", undefined, { timeout: 5000 });

    await waitFor(() => expect(tooltip).toHaveTextContent("github / pull_request.reopened"), {
      timeout: 5000,
    });
    expect(tooltip).toHaveTextContent("limitedList:58");
  });
});
