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

import { Box, Heading, Table, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiZap } from "react-icons/fi";
import { useParams } from "react-router-dom";

import { useEventServiceGetEvent, useEventServiceGetEvents } from "openapi/queries";
import type { DagRunState } from "openapi/requests/types.gen";

import { Alert, ProgressBar, RouterLink } from "src/system-components";

import { BreadcrumbRow, CrumbLink, CrumbStack, CrumbText } from "src/components/Breadcrumb";
import { ErrorAlert } from "src/components/ErrorAlert";
import { HeaderCard } from "src/components/HeaderCard";
import RenderedJsonField from "src/components/RenderedJsonField";
import { StateBadge } from "src/components/StateBadge";
import Time from "src/components/Time";

import { getErrorStatus, useAutoRefresh, useDocumentTitle } from "src/utils";
import { getTaskInstanceLink } from "src/utils/links";

const Row = ({ children, label }: PropsWithChildren<{ readonly label: string }>) => (
  <Table.Row>
    <Table.Cell whiteSpace="nowrap">{label}</Table.Cell>
    <Table.Cell>{children}</Table.Cell>
  </Table.Row>
);

export const ExternalEvent = () => {
  const { t: translate } = useTranslation(["browse", "common"]);
  const { eventId = "" } = useParams();

  const refetchInterval = useAutoRefresh({});

  // An event never changes, so it is fetched once: its payload can be large.
  const { data: event, error, isLoading } = useEventServiceGetEvent({ eventId: Number(eventId) });

  // The runs it started appear once the scheduler picks it up and then change state, and tasks that
  // wait for it are resumed later still. Both are kept current from the events list, which leaves
  // out the payload. Source and dedup key identify one event. Polling stops on an error.
  const { data: listed, error: listError } = useEventServiceGetEvents(
    { dedupKey: event?.dedup_key, limit: 1, source: event?.source },
    undefined,
    {
      enabled: event !== undefined,
      refetchInterval: ({ state }) => state.status !== "error" && refetchInterval,
    },
  );
  const current = listed?.events.find(({ id }) => id === event?.id);
  // The list returns every stored event with that source and dedup key, so an event it does not
  // return was deleted after the page loaded.
  const isGone = getErrorStatus(error) === 404 || (listed !== undefined && current === undefined);
  const triggeredRuns = current?.triggered_dagruns ?? event?.triggered_dagruns ?? [];
  const resolvedWaits = current?.resolved_waits ?? event?.resolved_waits ?? [];

  useDocumentTitle(`${translate("common:event_one")} ${eventId}`);

  return (
    <Box p={2}>
      <BreadcrumbRow aria-label={translate("common:breadcrumb")} data-testid="event-breadcrumb" mb={3}>
        <CrumbLink shape={{ hasNotch: false, hasPoint: true }} to="/external_events">
          <CrumbStack caption={translate("common:nav.browse")} value={translate("common:browse.events")} />
        </CrumbLink>
        <CrumbText shape={{ hasNotch: true, hasPoint: false }}>
          <CrumbStack caption={translate("common:event_one")} isCurrent value={eventId} />
        </CrumbText>
      </BreadcrumbRow>
      {isGone ? (
        <Alert mb={2} status="info" title={translate("events.notFound.title")}>
          {translate("events.notFound.description")}{" "}
          <RouterLink to="/external_events">{translate("events.notFound.backToList")}</RouterLink>
        </Alert>
      ) : (
        <ErrorAlert error={error ?? listError} />
      )}
      <ProgressBar size="xs" visibility={isLoading ? "visible" : "hidden"} />
      {event === undefined || isGone ? undefined : (
        <>
          <HeaderCard
            icon={<FiZap />}
            stats={[
              { label: translate("events.columns.source"), value: event.source },
              { label: translate("events.columns.type"), value: event.type },
              { label: translate("events.columns.receivedAt"), value: <Time datetime={event.received_at} /> },
              { label: translate("events.columns.dedupKey"), value: event.dedup_key },
            ]}
            title={event.id}
            type="event"
          />
          <Table.Root mt={2} striped>
            <Table.Body>
              <Row label={translate("events.columns.occurredAt")}>
                <Time datetime={event.occurred_at} />
              </Row>
              <Row label={translate("events.columns.keys")}>
                <RenderedJsonField content={event.keys} />
              </Row>
              <Row label={translate("events.columns.payload")}>
                <RenderedJsonField content={event.payload} />
              </Row>
            </Table.Body>
          </Table.Root>
          <Heading mt={4} size="md">
            {translate("events.columns.triggeredRuns")}
          </Heading>
          {/* The API leaves out the runs of Dags the user cannot read, so an empty list is not
              shown as "this event started nothing". */}
          <Text color="fg.muted" fontSize="sm" mb={2}>
            {translate("events.triggeredRunsNote")}
          </Text>
          {triggeredRuns.length === 0 ? undefined : (
            <Table.Root data-testid="event-triggered-runs" striped>
              <Table.Header>
                <Table.Row>
                  <Table.ColumnHeader>{translate("common:dagId")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:runId")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:state")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:dagRun.runAfter")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:startDate")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:endDate")}</Table.ColumnHeader>
                </Table.Row>
              </Table.Header>
              <Table.Body>
                {triggeredRuns.map((run) => (
                  <Table.Row key={`${run.dag_id}/${run.run_id}`}>
                    <Table.Cell>
                      <RouterLink to={`/dags/${run.dag_id}`}>{run.dag_id}</RouterLink>
                    </Table.Cell>
                    <Table.Cell>
                      <RouterLink to={`/dags/${run.dag_id}/runs/${run.run_id}`}>{run.run_id}</RouterLink>
                    </Table.Cell>
                    <Table.Cell>
                      <StateBadge state={run.state as DagRunState}>
                        {translate(`common:states.${run.state}`)}
                      </StateBadge>
                    </Table.Cell>
                    <Table.Cell>
                      <Time datetime={run.run_after} />
                    </Table.Cell>
                    <Table.Cell>
                      <Time datetime={run.start_date} />
                    </Table.Cell>
                    <Table.Cell>
                      <Time datetime={run.end_date} />
                    </Table.Cell>
                  </Table.Row>
                ))}
              </Table.Body>
            </Table.Root>
          )}
          <Heading mt={4} size="md">
            {translate("events.resolvedWaits")}
          </Heading>
          <Text color="fg.muted" fontSize="sm" mb={2}>
            {translate("events.resolvedWaitsNote")}
          </Text>
          {resolvedWaits.length === 0 ? undefined : (
            <Table.Root data-testid="event-resolved-waits" striped>
              <Table.Header>
                <Table.Row>
                  <Table.ColumnHeader>{translate("common:dagId")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:runId")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:taskId")}</Table.ColumnHeader>
                  <Table.ColumnHeader>{translate("common:mapIndex")}</Table.ColumnHeader>
                  <Table.ColumnHeader>
                    {translate("common:taskInstance.eventWait.resolvedAt")}
                  </Table.ColumnHeader>
                </Table.Row>
              </Table.Header>
              <Table.Body>
                {resolvedWaits.map((wait) => (
                  <Table.Row
                    key={`${wait.dag_id}/${wait.run_id}/${wait.task_id}/${wait.map_index}/${wait.region_id}/${wait.region_index}`}
                  >
                    <Table.Cell>
                      <RouterLink to={`/dags/${wait.dag_id}`}>{wait.dag_id}</RouterLink>
                    </Table.Cell>
                    <Table.Cell>
                      <RouterLink to={`/dags/${wait.dag_id}/runs/${wait.run_id}`}>{wait.run_id}</RouterLink>
                    </Table.Cell>
                    <Table.Cell>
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
                        {wait.task_id}
                      </RouterLink>
                    </Table.Cell>
                    <Table.Cell>{wait.map_index >= 0 ? wait.map_index : undefined}</Table.Cell>
                    <Table.Cell>
                      <Time datetime={wait.resolved_at} />
                    </Table.Cell>
                  </Table.Row>
                ))}
              </Table.Body>
            </Table.Root>
          )}
        </>
      )}
    </Box>
  );
};
