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
import type { PropsWithChildren } from "react";

import { Box, Heading, Table } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { useEventServiceGetEventWaits } from "openapi/queries";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { RouterLink } from "src/system-components";

import RenderedJsonField from "src/components/RenderedJsonField";
import Time from "src/components/Time";

import { isStatePending } from "src/utils";

type Props = {
  readonly refetchInterval: number | false;
  readonly taskInstance: TaskInstanceResponse;
};

/**
 * The wait of the current attempt of a task instance in any state, so that a wait that ended still
 * shows what the task waited for and the event that resumed it.
 *
 * It is read from the collection, which answers with no entry for a task instance that never
 * waited. The endpoint of a single wait answers 404 for it, which every such task would log as a
 * failed request. A retry or a clear gives the task instance a new id, which is part of the query
 * key: the next attempt never shows the wait of the previous one.
 */
const useEventWait = ({ refetchInterval, taskInstance }: Props) => {
  const params = {
    dagId: taskInstance.dag_id,
    dagRunId: taskInstance.dag_run_id,
    mapIndex: taskInstance.map_index,
    regionId: taskInstance.region_id,
    regionIndex: taskInstance.region_index,
    taskId: taskInstance.task_id,
  };

  const { data } = useEventServiceGetEventWaits(params, [{ ...params, taskInstanceId: taskInstance.id }], {
    refetchInterval: ({ state }) => {
      // A user who may not read events is refused every time.
      if (state.status === "error") {
        return false;
      }
      // The wait and the task instance are read separately, so the wait can still say "waiting"
      // for a task instance that has since finished. It is read again until it says how it ended.
      const isOutdated =
        state.data?.event_waits[0]?.waiting === true && taskInstance.state !== "awaiting_event";

      return (isStatePending(taskInstance.state) || isOutdated) && refetchInterval;
    },
    // A task instance can wait more than once in one attempt.
    staleTime: 0,
  });

  return data?.event_waits[0];
};

const Row = ({ children, label }: PropsWithChildren<{ readonly label: string }>) => (
  <Table.Row>
    <Table.Cell>{label}</Table.Cell>
    <Table.Cell>{children}</Table.Cell>
  </Table.Row>
);

export const EventWaitInfo = ({ refetchInterval, taskInstance }: Props) => {
  const { t: translate } = useTranslation(["common", "browse"]);
  const wait = useEventWait({ refetchInterval, taskInstance });

  if (wait === undefined) {
    return undefined;
  }

  return (
    <Box data-testid="event-wait-info" py={1}>
      <Heading py={1} size="sm">
        {translate("taskInstance.eventWait.title")}
      </Heading>
      <Table.Root striped>
        <Table.Body>
          <Row label={translate("browse:events.columns.source")}>{wait.source}</Row>
          <Row label={translate("browse:events.columns.type")}>{wait.type}</Row>
          <Row label={translate("taskInstance.eventWait.match")}>
            <RenderedJsonField content={wait.match} />
          </Row>
          <Row label={translate("taskInstance.eventWait.waitingSince")}>
            <Time datetime={wait.created_at} />
          </Row>
          <Row label={translate("taskInstance.eventWait.matchAfter")}>
            <Time datetime={wait.match_after} />
          </Row>
          {wait.waiting ? (
            <Row label={translate("taskInstance.eventWait.timeoutAt")}>
              {wait.timeout_at === null ? (
                translate("taskInstance.eventWait.noTimeout")
              ) : (
                <Time datetime={wait.timeout_at} />
              )}
            </Row>
          ) : undefined}
          {wait.resolved_at === null ? undefined : (
            <Row label={translate("taskInstance.eventWait.resolvedAt")}>
              <Time datetime={wait.resolved_at} />
            </Row>
          )}
          {/* It timed out, or the state of the task instance was set by hand. */}
          {wait.waiting || wait.resolved_at !== null ? undefined : (
            <Row label={translate("taskInstance.eventWait.resolvedAt")}>
              {translate("taskInstance.eventWait.endedWithoutEvent")}
            </Row>
          )}
          {/* A resolved wait outlives its event, which the retention period deletes. */}
          {wait.event_id === null ? undefined : (
            <Row label={translate("event_one")}>
              <RouterLink to={`/external_events/${wait.event_id}`}>{wait.event_id}</RouterLink>
            </Row>
          )}
        </Table.Body>
      </Table.Root>
    </Box>
  );
};
