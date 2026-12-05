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
import { Box, HStack } from "@chakra-ui/react";
import type { ColumnDef } from "@tanstack/react-table";
import type { TFunction } from "i18next";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";

import { useEventServiceGetEvents } from "openapi/queries";
import { $CreateEventBody } from "openapi/requests/schemas.gen";
import type {
  DagRunEventReference,
  DagRunState,
  EventSummaryResponse,
  TaskInstanceEventWaitReference,
} from "openapi/requests/types.gen";

import { RouterLink } from "src/system-components";

import { ListPopover } from "src/components/Assets/ListPopover";
import { DataTable } from "src/components/DataTable";
import type { DataTableFeatures } from "src/components/DataTable/features";
import { useTableURLState } from "src/components/DataTable/useTableUrlState";
import { ErrorAlert } from "src/components/ErrorAlert";
import { FilterBar } from "src/components/FilterBar";
import RenderedJsonField from "src/components/RenderedJsonField";
import { StateBadge } from "src/components/StateBadge";
import Time from "src/components/Time";

import { SearchParamsKeys } from "src/constants/searchParams";
import {
  useAutoRefresh,
  useDocumentTitle,
  useFiltersHandler,
  type FilterableSearchParamsKeys,
} from "src/utils";
import { getTaskInstanceLink } from "src/utils/links";

type EventRow = { row: { original: EventSummaryResponse } };

// The API compares source, type and dedup key for equality and answers 422 for a value that no event
// can have. Such a value matches nothing, so it is not sent.
const eventIdentifier = new RegExp($CreateEventBody.properties.source.pattern, "u");

const canMatchAnEvent = (identifier: string | undefined) =>
  identifier === undefined || eventIdentifier.test(identifier);

/**
 * The runs an event started. The API only sends the runs of Dags the user can read, so an event
 * that shows none may still have started some: nothing is said about an empty list.
 */
const TriggeredRuns = ({ runs }: { readonly runs: Array<DagRunEventReference> }) => {
  const { t: translate } = useTranslation("common");
  const items = runs.map((run) => ({
    key: `${run.dag_id}/${run.run_id}`,
    label: (
      <HStack as="span" gap={1}>
        <StateBadge state={run.state as DagRunState} />
        <RouterLink to={`/dags/${run.dag_id}/runs/${run.run_id}`}>{run.dag_id}</RouterLink>
      </HStack>
    ),
  }));
  const [onlyItem] = items;

  if (onlyItem === undefined) {
    return undefined;
  }

  return items.length === 1 ? (
    onlyItem.label
  ) : (
    <ListPopover items={items} noun={translate("dagRun", { count: items.length })} />
  );
};

/**
 * The task instances an event resumed, which waited for it. Narrowed by the API like the runs above,
 * so nothing is said about an empty list here either.
 */
const ResumedTaskInstances = ({ waits }: { readonly waits: Array<TaskInstanceEventWaitReference> }) => {
  const { t: translate } = useTranslation("common");
  const items = waits.map((wait) => ({
    key: `${wait.dag_id}/${wait.run_id}/${wait.task_id}/${wait.map_index}/${wait.region_id}/${wait.region_index}`,
    label: (
      <RouterLink
        to={getTaskInstanceLink({
          dag_id: wait.dag_id,
          dag_run_id: wait.run_id,
          map_index: wait.map_index,
          region_id: wait.region_id,
          region_index: wait.region_index,
          task_id: wait.task_id,
        })}
      >
        {`${wait.dag_id} / ${wait.task_id}${wait.map_index >= 0 ? ` [${wait.map_index}]` : ""}`}
      </RouterLink>
    ),
  }));
  const [onlyItem] = items;

  if (onlyItem === undefined) {
    return undefined;
  }

  return items.length === 1 ? (
    onlyItem.label
  ) : (
    <ListPopover items={items} noun={translate("taskInstance", { count: items.length })} />
  );
};

const createColumns = (translate: TFunction): Array<ColumnDef<DataTableFeatures, EventSummaryResponse>> => [
  {
    accessorKey: "id",
    cell: ({ row: { original } }: EventRow) => (
      <RouterLink fontWeight="bold" to={`/external_events/${original.id}`}>
        {original.id}
      </RouterLink>
    ),
    header: translate("events.columns.id"),
  },
  {
    accessorKey: "source",
    header: translate("events.columns.source"),
  },
  {
    accessorKey: "type",
    header: translate("events.columns.type"),
  },
  {
    accessorKey: "keys",
    cell: ({ row: { original } }: EventRow) => <RenderedJsonField collapsed content={original.keys} />,
    enableSorting: false,
    header: translate("events.columns.keys"),
  },
  {
    accessorKey: "received_at",
    cell: ({ row: { original } }: EventRow) => <Time datetime={original.received_at} />,
    header: translate("events.columns.receivedAt"),
  },
  {
    accessorKey: "occurred_at",
    cell: ({ row: { original } }: EventRow) => <Time datetime={original.occurred_at} />,
    header: translate("events.columns.occurredAt"),
  },
  {
    accessorKey: "triggered_dagruns",
    cell: ({ row: { original } }: EventRow) => <TriggeredRuns runs={original.triggered_dagruns} />,
    enableSorting: false,
    header: translate("events.columns.triggeredRuns"),
  },
  {
    accessorKey: "resolved_waits",
    cell: ({ row: { original } }: EventRow) => <ResumedTaskInstances waits={original.resolved_waits} />,
    enableSorting: false,
    header: translate("events.columns.resumedTaskInstances"),
  },
];

const eventsFilterKeys: Array<FilterableSearchParamsKeys> = [
  SearchParamsKeys.EVENT_SOURCE,
  SearchParamsKeys.EXTERNAL_EVENT_TYPE,
  SearchParamsKeys.DEDUP_KEY,
  SearchParamsKeys.RECEIVED_AT_RANGE,
];

export const ExternalEvents = () => {
  const { t: translate } = useTranslation(["browse", "common"]);

  useDocumentTitle(translate("common:browse.events"));

  const { setTableURLState, tableURLState } = useTableURLState();
  const refetchInterval = useAutoRefresh({});
  const [searchParams] = useSearchParams();
  const { filterConfigs, handleFiltersChange, initialValues } = useFiltersHandler(eventsFilterKeys);

  const columns = createColumns(translate);

  const { pagination, sorting } = tableURLState;
  const [sort] = sorting;
  const orderBy = sort ? [`${sort.desc ? "-" : ""}${sort.id}`] : ["-received_at"];

  // Space around a pasted value is not part of it.
  const getIdentifierFilter = (key: SearchParamsKeys) => {
    const value = searchParams.get(key)?.trim();

    return value === "" ? undefined : value;
  };
  const source = getIdentifierFilter(SearchParamsKeys.EVENT_SOURCE);
  const type = getIdentifierFilter(SearchParamsKeys.EXTERNAL_EVENT_TYPE);
  const dedupKey = getIdentifierFilter(SearchParamsKeys.DEDUP_KEY);
  const canMatch = [source, type, dedupKey].every(canMatchAnEvent);

  // Events arrive from outside Airflow and the runs they start follow a moment later, so the list is
  // kept current. Polling stops on an error.
  const { data, error, isLoading } = useEventServiceGetEvents(
    {
      dedupKey,
      limit: pagination.pageSize,
      offset: pagination.pageIndex * pagination.pageSize,
      orderBy,
      receivedAtGte: searchParams.get(SearchParamsKeys.RECEIVED_AT_GTE) ?? undefined,
      receivedAtLte: searchParams.get(SearchParamsKeys.RECEIVED_AT_LTE) ?? undefined,
      source,
      type,
    },
    undefined,
    {
      enabled: canMatch,
      placeholderData: (prev) => prev,
      refetchInterval: ({ state }) => state.status !== "error" && refetchInterval,
    },
  );
  // A query that is not sent still holds the rows of the previous filter as its placeholder.
  const events = canMatch ? (data?.events ?? []) : [];

  return (
    <Box px={2}>
      <DataTable
        columns={columns}
        data={events}
        errorMessage={<ErrorAlert error={error} />}
        filterActions={
          <FilterBar
            configs={filterConfigs}
            initialValues={initialValues}
            onFiltersChange={handleFiltersChange}
          />
        }
        initialState={tableURLState}
        isLoading={isLoading}
        modelName="browse:events.event"
        onStateChange={setTableURLState}
        total={canMatch ? data?.total_entries : 0}
      />
    </Box>
  );
};
