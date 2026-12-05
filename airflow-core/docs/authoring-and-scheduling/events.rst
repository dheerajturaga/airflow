 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _events:

Events
======

|experimental|

.. versionadded:: 3.5.0

An event records something that happened outside Airflow: a pull request was labeled, a dbt Cloud job
finished, an incident was opened. A producer sends the event to Airflow through the REST API, Airflow stores
it, and every Dag that subscribes to it gets one run for it. A task of a run that is already under way can
wait for an event as well, see :ref:`events-waiting`.

.. note::

    Other parts of Airflow have similar names and are not what this page describes.
    :doc:`Event-driven scheduling <event-scheduling>` is about asset watchers, ``EventsTimetable`` runs a Dag
    at a fixed list of dates, and the entries of the :doc:`audit log </security/audit_logs>` are called event
    logs in the REST API.

What an event is
----------------

An event has the following fields.

.. list-table::
   :header-rows: 1
   :widths: 16 18 66

   * - Field
     - Set by
     - Meaning
   * - ``id``
     - Airflow
     - The identifier of the stored event.
   * - ``source``
     - Producer
     - The system the event comes from, for example ``github`` or ``dbt_cloud``.
   * - ``type``
     - Producer
     - What happened, in the vocabulary of the source, for example ``pull_request.labeled``.
   * - ``dedup_key``
     - Producer, optional
     - The producer's own identifier of the delivery. It is unique together with ``source``. Airflow
       generates one when the producer sends none.
   * - ``keys``
     - Producer, optional
     - Correlation keys: a flat mapping of strings to strings, for example
       ``{"repo": "apache/airflow", "pr_number": "42"}``. Subscriptions match on them.
   * - ``payload``
     - Producer, optional
     - A JSON object for the Dags that the event starts. Airflow reads it only to fill the run conf that a
       subscription asks for.
   * - ``occurred_at``
     - Producer, optional
     - When the source says it happened.
   * - ``received_at``
     - Airflow
     - When Airflow stored the event.

Three properties follow from these fields:

* **A delivery is stored once.** ``source`` and ``dedup_key`` together identify a delivery. When a producer
  sends the same delivery again, for example because the first response was lost, Airflow returns the event
  it already stored and starts nothing a second time.
* **Dags select events by correlation keys.** The producer decides which values identify what the event is
  about and sends them as ``keys``. A Dag author names the keys, and their values, that a Dag reacts to.
  Airflow never searches the payload to decide whether an event matches.
* **Airflow records when the event arrived.** ``received_at`` is set by Airflow, not by the producer. It is
  the ``run_after`` of the runs that the event starts, and the time that retention counts from.

How events differ from assets and asset watchers
------------------------------------------------

:doc:`Assets <asset-scheduling>` and events both start Dag runs in response to something other than the
time, but they describe different things. An asset event says that data changed. An event says that
something happened. Choose by what the message means.

.. list-table::
   :header-rows: 1
   :widths: 22 39 39

   * -
     - Asset events
     - Events
   * - Meaning
     - A piece of data was updated.
     - Something happened in a system outside Airflow.
   * - Produced by
     - Tasks through ``outlets``, the REST API, and asset watchers.
     - Producers through ``POST /api/v2/events``.
   * - Runs
     - One run per asset event by default. One run consumes several asset events when the asset condition
       uses ``&`` or when ``batch_asset_events`` is enabled.
     - Always one run per event in every Dag that subscribes to it. Events are never combined.
   * - What a Dag selects
     - Assets, combined with ``|`` and ``&``.
     - A ``source``, a ``type``, and equality on correlation ``keys``.
   * - What the run receives
     - ``triggering_asset_events``, with the ``extra`` of each asset event.
     - ``triggering_events``, with the ``keys`` and ``payload`` of the event, and run conf filled from the
       payload.
   * - The same thing sent twice
     - Two asset events.
     - One event, when the producer sends a ``dedup_key``.
   * - Asset graph and lineage
     - Part of both.
     - Part of neither. Events do not appear in the asset views.

An :doc:`asset watcher <event-scheduling>` is the pull side of asset scheduling: a trigger runs in the
triggerer, polls an external system or reads a message queue, and every message becomes an asset event.
Events are pushed: the producer calls Airflow, and no trigger and no triggerer take part. Asset watchers are
not changed by events and keep producing asset events.

.. _events-sending:

Sending events
--------------

A producer sends an event with ``POST /api/v2/events``. The request is authenticated like every request to
the :doc:`public API </security/api>`, and the caller needs the permission to create events, described in
:ref:`events-permissions`.

.. code-block:: bash

    ENDPOINT_URL="http://localhost:8080"
    curl -X POST "${ENDPOINT_URL}/api/v2/events" \
      -H "Authorization: Bearer <JWT-TOKEN>" \
      -H "Content-Type: application/json" \
      -d '{
        "source": "github",
        "type": "pull_request.labeled",
        "dedup_key": "72d3162e-cc78-11e3-81ab-4c9367dc0958",
        "keys": {"repo": "apache/airflow", "label": "preview"},
        "payload": {"pull_request": {"number": 42, "head": {"sha": "abc123"}}},
        "occurred_at": "2026-11-19T11:59:00Z"
      }'

``source`` and ``type`` are required. The other fields are optional:

* ``source``, ``type`` and ``dedup_key`` are each 1 to 250 printable ASCII characters, without spaces.
* Without a ``dedup_key`` Airflow generates one, so the event is always stored as a new event.
* ``keys`` defaults to an empty mapping. Its values have to be strings: send ``"42"``, not ``42``. The
  compact JSON encoding of ``keys`` can be at most 16384 bytes (16 KiB).
* ``payload`` defaults to an empty object and has to be a JSON object.
* ``occurred_at`` has to include a timezone and lie between ``1970-01-01T00:00:01Z`` and
  ``2038-01-19T03:14:07Z``, the range that every supported database stores.

The response body is the stored event:

.. code-block:: json

    {
      "id": 1,
      "source": "github",
      "type": "pull_request.labeled",
      "dedup_key": "72d3162e-cc78-11e3-81ab-4c9367dc0958",
      "keys": {"repo": "apache/airflow", "label": "preview"},
      "payload": {"pull_request": {"number": 42, "head": {"sha": "abc123"}}},
      "occurred_at": "2026-11-19T11:59:00Z",
      "received_at": "2026-11-19T12:00:00.123456Z",
      "triggered_dagruns": [],
      "resolved_waits": []
    }

The status code tells what Airflow did with the request.

.. list-table::
   :header-rows: 1
   :widths: 14 86

   * - Status
     - Meaning
   * - ``201``
     - The event was stored, and a run was queued for every Dag with a subscription that matches it.
   * - ``200``
     - An event with this ``source`` and ``dedup_key`` was stored before. That event is returned as it was
       stored. The content of the repeated request is ignored and nothing is queued again.
   * - ``401``, ``403``
     - The request is not authenticated, or the caller is not allowed to create events.
   * - ``413``
     - The payload is larger than :ref:`[events] max_payload_size <config:events__max_payload_size>` allows,
       or the keys are larger than 16384 bytes.
   * - ``422``
     - The request body is not valid.
   * - ``429``
     - The source has sent more events than
       :ref:`[events] max_events_per_minute_per_source <config:events__max_events_per_minute_per_source>`
       allows.

Repeated deliveries
~~~~~~~~~~~~~~~~~~~

Send the identifier that the source gives to a delivery as ``dedup_key``. A producer can then repeat a
request whose response it did not see: the first request is answered with ``201``, every later one with
``200`` and the event that the first request stored. Only the first request queues runs.

The scheduler creates the runs, and resumes the tasks that :ref:`wait for the event <events-waiting>`, after
the request has returned. ``triggered_dagruns`` and ``resolved_waits`` are therefore empty in a ``201``
response. Read the event again later to see the runs it started and the tasks it resumed, as described in
:ref:`events-inspecting`.

Size limits
~~~~~~~~~~~

:ref:`[events] max_payload_size <config:events__max_payload_size>` limits the size of ``payload``, to
1048576 bytes (1 MiB) by default. Airflow measures the compact JSON encoding of the payload in UTF-8,
without whitespace between tokens. The other fields of the request, and the way the producer formats the
request body, do not count. A larger payload is rejected with ``413`` and no event is stored.

``keys`` are measured in the same way and can be at most 16384 bytes (16 KiB). This limit is fixed and
cannot be configured. Larger keys are rejected with ``413`` as well. Correlation keys identify what an event
is about; data belongs in the payload.

Rate limit
~~~~~~~~~~

:ref:`[events] max_events_per_minute_per_source <config:events__max_events_per_minute_per_source>` limits
how many events an API server process accepts for one ``source``, to 600 per minute by default. Each
process keeps a budget of that many events per source and refills it continuously at that many events per
minute. A request that finds the budget empty is rejected with ``429``, and the ``Retry-After`` header of
the response gives the number of seconds after which the source can send again.

* The budget is kept in memory by each API server process. With several API server processes, the number of
  events a deployment accepts for a source grows with the number of processes.
* A repeated delivery uses the budget like a new event. So does a request that is rejected with ``413``, or
  with ``422`` for what its ``payload`` or ``keys`` contain or for an ``occurred_at`` outside the range
  given above.
* Setting the option to ``0`` turns the limit off.

Requests that are rejected as invalid
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A request is rejected with ``422``, and no event is stored, when:

* ``source`` or ``type`` is missing;
* ``source``, ``type`` or ``dedup_key`` breaks the rule for identifiers, 1 to 250 printable ASCII
  characters without spaces;
* a value in ``keys`` is not a string, ``payload`` is not a JSON object, or ``occurred_at`` has no timezone
  or is outside the range given above;
* ``payload`` or ``keys`` of an otherwise valid request contains a value that JSON cannot represent: the
  numbers ``NaN`` and ``Infinity``, or a string that cannot be encoded in UTF-8;
* ``payload`` or ``keys`` of an otherwise valid request contains something that not every supported
  database stores unchanged: the NUL character (``\u0000``) in a string, more than 100 levels of objects
  and arrays inside each other, an integer below -2\ :sup:`63` or above 2\ :sup:`64`\ -1, or the name of an
  object member that is longer than 65535 bytes;
* ``payload`` or ``keys`` of an otherwise valid request contains, at any depth, an object with a member
  whose name is one of Airflow's reserved serialization keys: ``__classname__``, ``__version__``,
  ``__data__``, ``__id__``, ``__cache__``, ``__type``, ``__source`` or ``__var``. Airflow applies the same
  rule to Dag run conf, XCom values and Human-in-the-loop input, and the payload of an event fills the conf
  of the runs it starts. The response names the object and the keys it holds. A producer whose data has
  such a member has to rename it before it sends the event;
* the body contains a field other than ``source``, ``type``, ``dedup_key``, ``keys``, ``payload`` and
  ``occurred_at``.

.. warning::

    Payloads are stored as they are sent. API responses mask the values of payload entries whose names look
    sensitive, such as ``password`` or ``token``, but the stored payload is not changed, and tasks and
    listeners receive it as it was sent. Do not put secrets in an event.

.. _events-permissions:

Permissions
-----------

Events are a resource of their own in the :doc:`auth manager </core-concepts/auth-manager/index>`. Reading
events and sending events are separate permissions: the auth manager method ``is_authorized_event`` is asked
with the method ``GET`` for the endpoints that read events and with ``POST`` for ``POST /api/v2/events``.
Events cannot be changed or deleted through the API.

In the :doc:`simple auth manager </core-concepts/auth-manager/simple/index>` the roles hold these
permissions:

.. list-table::
   :header-rows: 1
   :widths: 20 40 40

   * - Role
     - Read events
     - Send events
   * - ``viewer``
     - Yes
     - No
   * - ``user``
     - Yes
     - No
   * - ``op``
     - Yes
     - Yes
   * - ``admin``
     - Yes
     - Yes

A producer therefore needs a token of a user with the ``op`` or ``admin`` role.

Other auth managers map the resource to their own permission model. See
:doc:`the FAB auth manager <apache-airflow-providers-fab:auth-manager/access-control>`,
:doc:`the Keycloak auth manager <apache-airflow-providers-keycloak:auth-manager/manage/permissions>` and
:doc:`the AWS auth manager <apache-airflow-providers-amazon:auth-manager/manage/index>`. An auth manager
that does not implement ``is_authorized_event`` denies every request for events. That includes versions of
these providers that were released before events existed.

A few rules apply whatever the auth manager:

* The permission covers all events. A caller who may send events may send events of any source and type, and
  a caller who may read events may read every event with its payload.
* A caller who sends a delivery that is already stored gets the stored event back, with its keys and
  payload. The permission to send events therefore lets a caller read any event whose ``source`` and
  ``dedup_key`` it knows, without the permission to read events.
* Sending an event requires no permission on the Dags that it starts. A Dag that subscribes to events gets a
  run from every caller who may send events, whether or not that caller may trigger the Dag manually. As
  with assets, the Dag author allows this by subscribing. The same holds for a task that waits for an
  event: every caller who may send events can resume it.
* The runs that an event started and the task instances that it resumed are shown only for Dags that the
  caller may read, so ``triggered_dagruns`` and ``resolved_waits`` can be empty for one caller and not for
  another.
* Reading the subscriptions of a Dag requires read access to the Dag and to events. Reading the events that
  started a Dag run requires read access to the runs of the Dag and to events. Reading what a task instance
  waits for requires read access to the task instances of the Dag and to events. The list of waits of every
  Dag holds only the waits of Dags that the caller may read.

:doc:`/security/api_permissions_ref` lists the permission of every endpoint.

.. _events-scheduling:

Scheduling a Dag on events
--------------------------

An :class:`~airflow.sdk.EventSubscription` names the events a Dag reacts to. Pass it as the ``schedule`` of
the Dag:

.. code-block:: python

    from airflow.sdk import EventSubscription, Param, dag, task

    preview_requested = EventSubscription(
        source="github",
        type="pull_request.labeled",
        match={"repo": "apache/airflow", "label": "preview"},
        conf={"pr_number": "pull_request.number", "sha": "pull_request.head.sha"},
    )


    @dag(
        schedule=preview_requested,
        params={
            "pr_number": Param(None, type=["null", "integer"]),
            "sha": Param(None, type=["null", "string"]),
        },
    )
    def deploy_preview():
        @task
        def build(params: dict):
            print(f"Building pull request {params['pr_number']} at commit {params['sha']}")

        build()


    deploy_preview()

The request in :ref:`events-sending` starts one run of this Dag, with ``pr_number`` set to ``42`` and ``sha``
set to ``abc123``.

The fields of a subscription are:

* ``source`` and ``type``, which are required. The subscription selects the events whose ``source`` and
  ``type`` are equal to them. Both follow the same rule as in an event: 1 to 250 printable ASCII characters,
  without spaces.
* ``match``, which is optional. It narrows the selection by correlation keys.
* ``conf``, which is optional. It fills the conf of the run from the payload of the event.

The same class describes the events that a task waits for, see :ref:`events-waiting`. There, a value in
``match`` can also be a :class:`~airflow.sdk.FromRun`, which a subscription used as a ``schedule`` rejects,
because no run exists yet when the event arrives.

A subscription is plain data. It holds no callables and no templates, so neither the API server nor the
scheduler runs code from a Dag file to decide whether an event matches.

Matching on correlation keys
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``match`` maps the names of correlation keys to the values the event has to carry. An event matches when
every entry of ``match`` is equal to the key of the same name in the event:

* An event that lacks one of the keys does not match.
* Keys of the event that ``match`` does not name can have any value.
* A subscription without ``match`` matches every event of its ``source`` and ``type``.
* Names and values are strings, and they are compared for equality. There are no patterns and no ranges.
* A name cannot be one of Airflow's reserved serialization keys (``__classname__``, ``__version__``,
  ``__data__``, ``__id__``, ``__cache__``, ``__type``, ``__source``, ``__var``). No event can carry a key of
  such a name, so the subscription could never match, and it is a ``ValueError`` when the Dag is parsed.

With the subscription above, an event with the keys ``{"repo": "apache/airflow", "label": "preview",
"pr_number": "42"}`` matches. An event with the keys ``{"repo": "apache/airflow"}`` does not, because it has
no ``label``.

More than one subscription
~~~~~~~~~~~~~~~~~~~~~~~~~~

``schedule`` also accepts a list of subscriptions. An event that matches any of them starts a run:

.. code-block:: python

    @dag(
        schedule=[
            EventSubscription(source="github", type="pull_request.labeled", match={"label": "preview"}),
            EventSubscription(source="gitlab", type="merge_request.labeled", match={"label": "preview"}),
        ],
    )
    def deploy_preview(): ...

* There is no way to require two events. Each event is acted on by itself.
* An event that matches several subscriptions of one Dag still starts one run of that Dag. The ``conf``
  mapping of only one of the matching subscriptions is applied. Which one depends on the order in which the
  Dag processor stored the subscriptions, not on their order in the list, so give subscriptions that can
  match the same event the same ``conf`` mapping.
* A list cannot mix subscriptions with assets. A Dag is scheduled by events, or by assets, or by time.

``schedule=preview_requested`` is short for ``schedule=EventTriggeredTimetable([preview_requested])``, with
:class:`~airflow.sdk.EventTriggeredTimetable` imported from ``airflow.sdk``.

Filling run conf from the payload
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``conf`` maps names of run conf entries to dotted paths into the payload. When an event matches, Airflow
follows each path and stores the value it finds under the name:

* Each segment of a path selects a key of a JSON object. A segment that is a non-negative integer selects an
  element of a JSON array, so ``commits.0.id`` is the ``id`` of the first element of ``commits``.
* The value keeps its JSON type. In the example, ``pr_number`` is the integer ``42``, while a correlation
  key is always a string.
* A path that the payload does not have is left out of the run conf.
* A key that contains a dot cannot be selected.
* A name cannot be one of Airflow's reserved serialization keys (``__classname__``, ``__version__``,
  ``__data__``, ``__id__``, ``__cache__``, ``__type``, ``__source``, ``__var``), which no Dag run conf can
  hold. A segment of a path cannot be one of them either, because no payload has a member of such a name.
  Such a subscription is a ``ValueError`` when the Dag is parsed.

The conf of an event-triggered run holds what the mapping produced and nothing else. A subscription without
``conf`` gives the run an empty conf. Correlation keys are not copied into the conf; a task reads them from
``triggering_events``.

The conf of the run is applied to the :ref:`params <concepts:params>` of the Dag in the same way as the conf
of a manually triggered run:

* When the scheduler creates the run, it merges the run conf over the params of the Dag and validates the
  result. A conf entry that has the name of a param becomes the value of that param and has to satisfy its
  schema.
* When that validation fails, the event starts no run of the Dag. The scheduler logs an error with the Dag,
  the event and the validation message, and does not try again. The event stays stored, and other events are
  not held back.
* In a task, ``params`` holds the params of the Dag with the run conf applied, as long as
  :ref:`[core] dag_run_conf_overrides_params <config:core__dag_run_conf_overrides_params>` is enabled,
  which is the default.
* As in every Dag with a schedule, each param needs a valid default value. The default is what a task sees
  when the payload does not have the path.

What the scheduler does with an event
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When an event is stored, the API server compares it with the subscriptions that the Dag processor last
stored for each Dag, and queues the event for every Dag with a matching subscription. The scheduler then
creates one run per queued event, oldest event first:

* The run has the run type ``event_triggered`` and is triggered by ``event``. Its run id starts with
  ``event_triggered__``.
* ``run_after`` of the run is the ``received_at`` of the event. Like an asset-triggered run, the run has no
  logical date and no data interval.
* ``max_active_runs`` of the Dag is respected. Events that cannot start a run yet stay queued, and the
  scheduler creates at most
  :ref:`[scheduler] max_dagruns_to_create_per_loop <config:scheduler__max_dagruns_to_create_per_loop>`
  event-triggered runs per scheduler loop.

Some consequences are worth knowing:

* An event is compared with the subscriptions that exist when it arrives. An event that was stored before a
  Dag subscribed to it does not start a run of that Dag later, and a change to a subscription applies to the
  events that arrive after the Dag processor has parsed the change.
* An event that arrives while a Dag is paused or draining is not queued for that Dag. Unpausing the Dag does
  not create a run for it. The same holds while Airflow considers the Dag stale: its file was removed from
  the bundle, its file fails to import, or its bundle is no longer active. Events that arrive in that time
  start no run of the Dag, not even after the Dag is parsed again.
* When a Dag stops using subscriptions as its schedule, the events that are still queued for it are dropped
  without a run, and the scheduler logs a warning.
* A Dag that sets ``allowed_run_types`` has to include ``event_triggered`` to use subscriptions as its
  schedule.

.. _events-triggering-events:

Reading the triggering event in a task
--------------------------------------

The context of a task in an event-triggered run has ``triggering_events``, a list with the event that
started the run. Each element has the attributes ``id``, ``source``, ``type``, ``keys``, ``payload``,
``occurred_at`` and ``received_at``.

.. code-block:: python

    @task
    def build(triggering_events: list):
        for event in triggering_events:
            print(f"{event.type} from {event.source}, received at {event.received_at}")
            print(f"Repository: {event.keys['repo']}")
            print(f"Commit: {event.payload['pull_request']['head']['sha']}")

The same variable is available in templates, see :ref:`templates-ref`:

.. code-block:: text

    {{ triggering_events[0].keys["repo"] }}
    {{ triggering_events[0].payload["pull_request"]["number"] }}

``triggering_events`` is also part of the context that Dag-level callbacks such as ``on_success_callback``
and ``on_failure_callback`` receive.

Keep the following in mind when a task reads the triggering event:

* The list is empty in a run that no event started, for example a manual run of the same Dag, and
  ``triggering_events[0]`` fails there. A task that has to work in such runs should take its input from
  ``params``, or loop over the list as the example does.
* The list is also empty once the event has been deleted by retention, for example when a task of an old
  run is cleared. The conf of the run is kept with the run.
* The list is also empty while the triggerer renders the trigger arguments of a task that sets
  ``start_from_trigger``, like ``triggering_asset_events`` is. Such a task can read what it needs from the
  conf of the run, which the ``conf`` mapping of the subscription fills.
* ``triggering_events`` needs Task SDK 1.5.0 or later on the worker. An older Task SDK sees the run as a
  manual run and has no ``triggering_events`` in the context. Tasks written with the Go, Java and TypeScript
  SDKs cannot read the triggering event yet.
* The content of an event comes from outside Airflow. Treat ``keys`` and ``payload`` as untrusted input, and
  do not build shell commands or SQL statements from them.

.. _events-waiting:

Waiting for an event in a task
------------------------------

A task can wait until an event arrives and then continue with it: a build waits for the checks of its pull
request, a load waits for the export it needs, a release waits for an approval.

While it waits, the task is in the state ``awaiting_event``:

* It holds no worker slot. The worker that started the task is free as soon as the task waits.
* It uses no trigger and no triggerer. The scheduler resumes the task.
* It occupies no pool slot and does not count towards ``max_active_tasks`` of its Dag. It does count towards
  ``max_active_tis_per_dag`` and ``max_active_tis_per_dagrun`` of its task, like a deferred task.

A wait of hours or days therefore costs nothing while no event arrives.

The operator and the decorator
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The standard provider has two ways to wait.
:class:`~airflow.providers.standard.operators.event.WaitForEventOperator` waits and returns the event:

.. exampleinclude:: /../../providers/standard/src/airflow/providers/standard/example_dags/example_wait_for_event.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_wait_for_event]
    :end-before: [END howto_operator_wait_for_event]

``@task.wait_for_event`` waits and then calls the decorated function with the event:

.. exampleinclude:: /../../providers/standard/src/airflow/providers/standard/example_dags/example_wait_for_event.py
    :language: python
    :dedent: 4
    :start-after: [START howto_decorator_wait_for_event]
    :end-before: [END howto_decorator_wait_for_event]

Both take a ``subscription`` and an optional ``timeout``. `The guide of the standard provider
<https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/operators/event.html>`_
describes them in full. The rest of this section describes what holds for every task that waits, whichever
way it is written.

The ``subscription`` is an :class:`~airflow.sdk.EventSubscription`, as in :ref:`events-scheduling`. Its
``source``, ``type`` and ``match`` select events in the same way. It cannot have a ``conf`` mapping, because a
wait starts no run whose conf could be filled.

.. _events-waiting-timing:

Which event ends a wait
~~~~~~~~~~~~~~~~~~~~~~~

A wait is ended by the earliest event that

* has the ``source`` and ``type`` of the subscription,
* carries every key in ``match`` with the value given there, and
* was received after the ``run_after`` of the task's Dag run.

Earliest and after refer to ``received_at``, the time Airflow stored the event, never to ``occurred_at``.
The lower bound is the run, not the moment the task starts to wait, which has these consequences:

* **The event can arrive before the task waits.** An event that was received after ``run_after`` but before
  the task reached the wait ends the wait, and the task continues at once. A run that starts late or an
  upstream task that takes long does not make the task miss its event.
* **Events from before the run do not count.** For a manual run, ``run_after`` is the time the run was
  triggered for. For a run that was created for a past date, such as a backfill run, events that were
  received since that date count.
* **The triggering event never ends a wait.** ``run_after`` of an event-triggered run is the
  ``received_at`` of the event that started it. That event is not after ``run_after``, so a task of the run
  that waits on a subscription the triggering event matches waits for the next such event.
* **A retried or cleared task finds the same event again.** Every try starts from ``run_after`` again. A task
  that failed after its event arrived does not wait for a second event when it runs again.
* **A second wait of the same try continues after the first.** When an operator waits again after it was
  resumed, the new wait starts after the event that ended the previous one, so successive waits of one try
  receive successive events.
* **Events are not consumed.** One event can end the waits of any number of tasks, in one run or in many,
  and can start Dag runs as well. Each wait is ended by one event.
* **Only a stored event ends a wait.** An event that :ref:`retention <events-retention>` has deleted is not
  found any more, for example by a task that is cleared long after its run.

When a task starts to wait, Airflow looks through the stored events of the subscription's ``source`` and
``type`` that were received since ``run_after``. This is part of the request with which the task starts to
wait, and it takes longer the more of those events there are, whether they match or not. Keep that in mind
for a run that is dated far back, such as a backfill run or a task that is cleared in an old run, when its
``source`` and ``type`` receive many events. A narrower ``type`` and a shorter
:ref:`retention <events-retention>` both shorten the search.

.. _events-waiting-from-run:

Matching the run with ``FromRun``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A value in ``match`` is usually fixed in the Dag file. To wait for an event about the thing a run works on,
use :class:`~airflow.sdk.FromRun` as the value. It stands for an entry of the conf of the task's Dag run:

.. exampleinclude:: /../../providers/standard/src/airflow/providers/standard/example_dags/example_wait_for_event.py
    :language: python
    :start-after: [START howto_operator_wait_for_event_from_run]
    :end-before: [END howto_operator_wait_for_event_from_run]

Every run of this Dag waits for the ``check_suite.completed`` event of its own pull request.

The value comes from the conf of the run and from nowhere else:

* In an event-triggered run, the conf is what the ``conf`` mapping of the schedule subscription read from the
  payload of the triggering event, as described in :ref:`events-scheduling`. In the example that is
  ``pr_number``.
* In any other run, it is the conf the run was created with, for example ``{"pr_number": "42"}`` given when
  the Dag is triggered manually.
* Default values of the :ref:`params <concepts:params>` of the Dag are not part of the conf, and ``FromRun``
  does not see them.
* The entry is read on the worker when the task starts to wait. It is read as data. Nothing is rendered.
* Correlation keys are strings. A conf entry that is a string is compared as it is, and an integer is
  compared as its decimal text, so the conf value ``42`` matches the key ``"42"``.
* When the conf has no such entry, or the entry is neither a string nor an integer, the task fails with a
  ``ValueError`` instead of waiting for an event that can never match. Its ``retries`` apply as for any
  other failure.
* The task fails in the same way when no event can carry the resulting ``match`` as its keys: its compact
  JSON encoding is larger than 16384 bytes, the limit for the ``keys`` of an event, or it contains the NUL
  character or a string that cannot be encoded in UTF-8.

``FromRun`` can only be used by a task that waits. A subscription used as the ``schedule`` of a Dag rejects
it.

.. _events-waiting-timeout:

Timeout
~~~~~~~

Without a ``timeout`` a task waits until a matching event arrives or a user marks or clears the task. With a
``timeout`` the wait ends after that time, counted from the moment the task starts to wait:

* The scheduler looks for waits whose timeout has passed every
  :ref:`[scheduler] trigger_timeout_check_interval <config:scheduler__trigger_timeout_check_interval>`
  seconds. Before it gives up on a wait, it looks for a matching event once more.
* When there is none, the task is resumed with an error in place of the event, and fails on a worker with
  ``EventTimeoutError`` from ``airflow.sdk.exceptions``.
* This is an ordinary task failure. ``retries``, ``on_failure_callback`` and listeners apply. A retry waits
  again for the full ``timeout``, and finds an event that arrived in the meantime.
* A wait times out only after the scheduler has read the stored events of its ``source`` and ``type``, which
  it does every :ref:`[events] sweep_interval <config:events__sweep_interval>` seconds. A timeout can
  therefore be handled up to ``sweep_interval`` later than ``trigger_timeout_check_interval``, in particular
  for the first task that waits for a ``source`` and ``type``. After a scheduler restart, and while the
  scheduler is behind on those events, it is handled later still. :ref:`events-waiting-resume` describes both
  cases.
* The scheduler does not put a timeout off for more than 5 minutes. After that it handles the timeout
  whatever it has read, and logs a warning.
* ``execution_timeout`` does not limit the time a task waits.

.. _events-waiting-result:

What the task receives
~~~~~~~~~~~~~~~~~~~~~~

The task continues with the event that ended its wait, as a dict with the keys ``id``, ``source``, ``type``,
``keys``, ``payload``, ``occurred_at`` and ``received_at``. The two times are ``datetime`` objects, and
``occurred_at`` is ``None`` when the producer did not send it. ``WaitForEventOperator`` returns the dict, and
the function of ``@task.wait_for_event`` receives it as the argument ``event``.

Airflow copies the event when it resumes the task:

* The whole event, with its payload, is stored on the task instance as an argument of the method that
  continues the task, and stays there until the task instance finishes.
* The return value of the task is stored as its :doc:`XCom </core-concepts/xcoms>`. For
  ``WaitForEventOperator`` that is the whole event a second time.

Both copies are independent of the stored event, so a downstream task can read the XCom after retention has
deleted the event. Each resumed task holds its own copies, and
:ref:`[events] max_payload_size <config:events__max_payload_size>` limits how large one can be. As with
``triggering_events``, the content comes from outside Airflow: treat ``keys`` and ``payload`` as untrusted
input.

.. _events-waiting-custom-operator:

Waiting in a custom operator
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Any operator can wait for an event by calling
:meth:`BaseOperator.wait_for_event() <airflow.sdk.BaseOperator.wait_for_event>` in ``execute``, in the way a
:doc:`deferrable operator <deferring>` calls ``defer``. The call does not return. The task stops there, and
when the wait is over a worker starts it again in the method that the call names.

.. code-block:: python

    from datetime import timedelta
    from typing import Any

    from airflow.sdk import BaseOperator, EventSubscription, FromRun
    from airflow.sdk.exceptions import EventTimeoutError


    class RequestApprovalOperator(BaseOperator):
        """Ask for the approval of a change and wait until it is given."""

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.subscription = EventSubscription(
                source="change_management",
                type="change.approved",
                match={"change_id": FromRun("change_id")},
            )

        @property
        def event_wait_subscriptions(self):
            return [self.subscription]

        def execute(self, context):
            # request_approval stands for a call to the system that will send the event.
            ticket = request_approval(context["dag_run"].conf["change_id"])
            self.wait_for_event(
                subscription=self.subscription,
                timeout=timedelta(days=2),
                method_name="execute_complete",
                kwargs={"ticket": ticket},
            )

        def execute_complete(self, context, event: dict[str, Any], ticket: str):
            if "error" in event:
                raise EventTimeoutError(event["error"])
            return {"ticket": ticket, "approved_by": event["payload"].get("approver")}

The operator can ask for the approval first and wait afterwards. An approval that is given before the task
waits is not lost, because the wait considers every event since the ``run_after`` of the run.

``wait_for_event`` takes keyword arguments only:

* ``subscription``: the events to wait for. A ``conf`` mapping in it is a ``ValueError``.
* ``timeout``: a ``timedelta`` or a number of seconds. ``None``, the default, waits without a limit.
* ``method_name``: the method of the operator that continues the task, ``execute_complete`` by default.
* ``kwargs``: further keyword arguments for that method. They are stored with the task instance while it
  waits, so they have to be values that Airflow can serialize.

The method is called as ``method_name(context, event=..., **kwargs)``:

* After a matching event, ``event`` is the dict described in :ref:`events-waiting-result`.
* After the timeout, ``event`` is ``{"error": "<message>", "error_type": "timeout"}``. Airflow does not fail
  the task for the operator: the method has to raise ``EventTimeoutError``, as the example does. A method
  that returns instead lets the task succeed.
* Its return value is the XCom of the task.
* It runs in a new process, possibly on another worker, like the method that a deferred task resumes in.
  Attributes that ``execute`` set on the operator are not there. Pass what the method needs in ``kwargs``.
* It can call ``wait_for_event`` again, to wait for a further event.

The property ``event_wait_subscriptions`` of the example is optional. The Dag processor reads it when it
parses the Dag, and stores the subscriptions it returns with the Dag, so that the wait is listed with the
:ref:`subscriptions of the Dag <events-inspecting>` before any run exists. The wait itself does not depend
on the property, and an operator that builds its subscription while it runs can leave it out. Because the
property is read while the Dag is parsed, an exception in it fails the import of the Dag, except for an
``AttributeError``: Airflow then takes the operator for one without the property and does not list the
wait. For a mapped task, the subscriptions passed to ``partial()`` are listed instead. A subscription with
a ``conf`` mapping in either place fails the import of the Dag as well, with a message that names the task.

``wait_for_event`` needs Task SDK 1.5.0 or later on the worker. Tasks written with the Go, Java and
TypeScript SDKs cannot wait for events yet.

.. _events-waiting-resume:

How a waiting task is resumed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

* When a task starts to wait, the API server looks for a matching event that is already stored. If there is
  one, the task does not enter ``awaiting_event``. It is scheduled again at once, with that event.
* Otherwise the scheduler resumes the task. Every
  :ref:`[events] sweep_interval <config:events__sweep_interval>` seconds, 5 by default, it reads the events
  that were stored since it last looked and compares them with the waits of the tasks in
  ``awaiting_event``. A waiting task is therefore resumed a few seconds after its event was stored. The
  request that sends the event does not wait for that.
* A resumed task is ``scheduled`` and then queued like any other task, so it needs a free pool slot and a
  free worker slot again before it continues.
* One sweep does a limited amount of work, so that many events or many waiting tasks do not hold up the
  scheduler loop. What is left is done by the next sweep. While the sweep is behind on the events of a
  ``source`` and ``type``, the tasks that wait for them are resumed later than ``sweep_interval``, and
  their timeouts are handled only after the sweep has caught up, or 5 minutes after they passed if it has
  not by then. While 1,000 or more timeouts are put off like this, timeouts that passed after them are
  handled later as well, whatever ``source`` and ``type`` their tasks wait for. The scheduler says in its
  log that it is behind, and that it has put timeouts off, each at most once a minute.
* A scheduler remembers how far it has read the events only while it runs. After a restart it reads the
  events of every ``source`` and ``type`` that tasks wait for again, from the time the task that has waited
  for them longest started to wait. It does so as fast as the limit of a sweep allows, and until it has
  caught up, the tasks that wait for that ``source`` and ``type`` are resumed later than
  ``sweep_interval``, and their timeouts are handled later as well, by up to 5 minutes. Schedulers that
  keep running are not affected, so restarting several schedulers one after the other avoids the delay.
* Setting ``sweep_interval`` to ``0`` or a negative value turns the sweep off. A task is then resumed only
  with an event that was already stored when it started to wait, or when its timeout passes. At that
  moment the scheduler still looks for a matching event before it fails the task. For that it reads every
  event of the ``source`` and ``type`` that was stored since the task started to wait, which can take long
  on a ``source`` and ``type`` with many events. A wait without a timeout never ends.

.. note::

    The sweep reads events by ``received_at``, which an API server sets from its own clock before the event
    is committed. For that to be reliable, four things together have to stay within 60 seconds: the largest
    difference between the clocks of any two of the API servers and schedulers, the time it takes to commit
    the request that sends an event, the time it takes to commit the request that starts a wait, and the
    time one sweep takes to read events. A sweep normally stops reading about a second after it started, so
    the last of the four is small unless the database is slow to answer. Outside these bounds a waiting
    task can miss an event. The look for an event when the timeout of a wait passes does not make up for
    that. It covers the events received since 60 seconds before the task started to wait, or since 60
    seconds before the last event that the sweep of this scheduler has read for the ``source`` and
    ``type``, whichever is later. A wait without a timeout gets no such look.

:ref:`events-inspecting` describes how a waiting task shows in the REST API and in the UI.

.. _events-waiting-dag-test:

Testing with ``dag.test()``
~~~~~~~~~~~~~~~~~~~~~~~~~~~

:ref:`dag.test() <concepts:debugging>` and ``airflow dags test`` run a Dag without a scheduler, so the test
run does the work of the scheduler for its own Dag run. While a task of the run waits, the test run looks
for a matching event once a second and applies the timeout of the wait. It then resumes the task in place
and continues with the downstream tasks. For every task that waits, it logs one line:

.. code-block:: text

    Waiting for an event for task wait_for_export (map_index=-1): source=warehouse type=export.finished match={'dataset': 'orders'}

Send the event through the REST API of an API server that uses the same metadata database, for example one
started with ``airflow standalone`` or ``airflow api-server``. The test run resumes the waiting tasks of
its own run only.

``airflow tasks test`` runs one task once and does not resume it. A task that waits is left in
``awaiting_event``.

.. _events-inspecting:

Inspecting events and subscriptions
-----------------------------------

REST API
~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Endpoint
     - Returns
   * - ``GET /api/v2/events``
     - The stored events without their payload, newest first.
   * - ``GET /api/v2/events/{event_id}``
     - One event, with its payload.
   * - ``GET /api/v2/dags/{dag_id}/eventSubscriptions``
     - The subscriptions of a Dag, as the Dag processor last stored them. ``kind=schedule`` returns only
       the ones that start runs, and ``kind=wait`` only the ones that tasks wait on.
   * - ``GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/triggeringEvents``
     - The events that started a Dag run, with their payload.
   * - ``GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/eventWaits``
     - What the task instances of a Dag run wait for, or waited for. ``~`` as ``dag_id`` or ``dag_run_id``
       stands for every Dag or every run.
   * - ``GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/eventWait``
     - What one task instance waits for, or waited for.

``GET /api/v2/events`` can be filtered with ``source``, ``type`` and ``dedup_key``, which compare for
equality, and with ``received_at_gte``, ``received_at_gt``, ``received_at_lte`` and ``received_at_lt``. The
values of ``source``, ``type`` and ``dedup_key`` follow the rule for the identifiers of an event. A value
that breaks it, for example one with a space, is rejected with ``422``. The list is paged with ``limit`` and
``offset`` and ordered with ``order_by``, which accepts ``id``, ``source``, ``type``, ``received_at``,
``occurred_at`` and ``dedup_key``.

.. code-block:: bash

    curl -X GET "${ENDPOINT_URL}/api/v2/events?source=github&type=pull_request.labeled" \
      -H "Authorization: Bearer <JWT-TOKEN>"

Every event in a response has ``triggered_dagruns``, the Dag runs that the event started, each with its
``dag_id``, ``run_id`` and ``state``. An empty list does not prove that no Dag subscribed to the event: the
run may not have been created yet, it may belong to a Dag that the caller cannot read, or the Dag may have
been paused, draining or stale when the event arrived.

Every event also has ``resolved_waits``, the task instances that the event resumed, each with its
``dag_id``, ``run_id``, ``task_id``, ``map_index`` and ``resolved_at``, the time the event resumed it. A
task instance of a mapped task, or one inside a task loop, also has ``region_id`` and ``region_index``,
which tell it apart from the other task instances of its task. Like ``triggered_dagruns``, the list holds
only task instances of Dags that the caller can read. It describes the current try of each task instance:
when a task that the event resumed is cleared or retried, its entry goes away, and it comes back when the
event resumes the new try. A task that was resumed by its timeout is not listed.

A wait is what a task instance waits for, or last waited for, in the state ``awaiting_event``. Each try of a
task instance has its own wait, and the two endpoints below return the wait of the current try, while the
task waits and afterwards. A wait in a response has the ``dag_id``, ``dag_run_id``, ``task_id`` and
``map_index`` of its task instance, with ``region_id`` and ``region_index`` as in ``resolved_waits``. It has
the ``source``, ``type`` and ``match`` of the wait, with every ``FromRun`` value replaced by the value that
was read from the conf of the run, and:

* ``waiting``, which is ``true`` while the task instance is in the state ``awaiting_event``;
* ``match_after``, the time after which an event has to be received to end the wait, as described in
  :ref:`events-waiting-timing`;
* ``created_at``, the time the task started to wait;
* ``timeout_at``, the time the wait times out. It is ``null`` for a wait without a timeout, and for a task
  instance that is no longer in the state ``awaiting_event``;
* ``resolved_at`` and ``event_id``, the time an event resumed the task and the identifier of that event.
  Both are ``null`` while the task waits and after a wait that timed out. ``event_id`` becomes ``null``
  again when the event is deleted, while ``resolved_at`` stays.

A wait whose ``waiting`` is ``false`` and whose ``resolved_at`` is ``null`` ended without an event, for
example because it timed out.

``GET .../eventWaits`` lists the waits of the task instances of a Dag run. With ``~`` as ``dag_id`` or
``dag_run_id`` it lists the waits of every Dag that the caller can read, or of every run. A task instance
that has not waited for an event is not in the list, so asking for the wait of such a task instance returns
an empty list and not ``404``. The list can be filtered with:

* ``task_id`` and ``map_index``, and ``region_id`` with ``region_index``, which select task instances.
  ``map_index`` is ``-1`` for a task instance that is not mapped;
* ``source`` and ``type``, which compare for equality with the source and type of the wait. As for
  ``GET /api/v2/events``, a value that breaks the rule for the identifiers of an event is rejected with
  ``422``;
* ``waiting``, to list only the waits of task instances that are waiting now (``true``), or only those of
  task instances that have left the state ``awaiting_event`` (``false``);
* ``resolved``, to list only the waits that an event resolved (``true``), or only the other ones
  (``false``), which are still waiting or ended without an event.

The list is paged with ``limit`` and ``offset`` and ordered with ``order_by``, which accepts ``created_at``,
``resolved_at``, ``task_id``, ``source`` and ``type``. Without ``order_by`` the wait that was created first
comes first.

To see which tasks are waiting for a kind of event, filter the waits of every Dag with ``waiting``,
``source`` and ``type``:

.. code-block:: bash

    curl -X GET "${ENDPOINT_URL}/api/v2/dags/~/dagRuns/~/eventWaits?waiting=true&source=github&type=pull_request.labeled" \
      -H "Authorization: Bearer <JWT-TOKEN>"

``GET .../eventWait`` returns the wait of one task instance. Use ``-1`` as ``map_index`` for a task instance
that is not mapped. The response is ``404`` when the task instance does not exist, and when its current try
has not waited for an event.

A subscription in a response has the ``source``, ``type``, ``match`` and ``conf`` of the subscription in the
Dag file, a ``kind`` and a ``task_id``:

* The kind ``schedule`` is a subscription that the Dag uses as its schedule. Its ``task_id`` is ``null``.
* The kind ``wait`` is a subscription that the task ``task_id`` waits on, as the operator declared it when
  the Dag was parsed. Its ``conf`` is empty. A ``FromRun`` value in its ``match`` is returned as
  ``{"__type": "from_run", "key": "pr_number"}``, because it has no value until a run exists.
* The kind ``cancel`` is reserved. No subscription has it in this release.

The subscriptions of the kind ``wait`` describe the Dag file, not the task instances that are waiting at
the moment. An operator that does not declare its subscription, see :ref:`events-waiting-custom-operator`,
waits without being listed.

Dag runs that events started have the ``run_type`` ``event_triggered`` and the ``triggered_by`` value
``event`` in the Dag run endpoints, and ``GET /api/v2/dags/{dag_id}/dagRuns`` can be filtered with
``run_type=event_triggered``. See the :doc:`/stable-rest-api-ref` for the full description of every
endpoint.

Events can also be created, read and listed on the command line with ``airflowctl events create``,
``airflowctl events get`` and ``airflowctl events list``. ``airflowctl events list`` returns every stored
event without its payload, oldest first, and has no filters.

UI
~~

* **Browse** > **Events** lists the stored events with their source, type, correlation keys, the times they
  were received and occurred, the Dag runs they started and the task instances they resumed. The list can
  be filtered by source, type, dedup key and the time an event was received. As in the REST API, the source,
  type and dedup key filters compare the whole value. Selecting an event opens a page with its payload, its
  keys, the Dag runs it started and the task instances it resumed. As in the REST API, only the runs and
  task instances of Dags that the user can read are shown.
* The page of an event-triggered Dag run shows the triggering event and links to it.
* A task that waits for an event has the state **Awaiting Event**, which has its own color and icon and is
  one of the choices in the task state filters.
* The page of a task instance shows the wait of its current try, while the task waits and afterwards: the
  source, type and match of the wait, since when the task waited, and the time after which an event has to
  be received to end the wait. While the task waits, the page also shows when the wait times out. Once an
  event has resumed the task, the page shows when that happened and links to the event. For a wait that
  ended without an event, for example because it timed out, the page says so. The wait is shown to users
  who may read events.
* The Dags list shows **Event** as the schedule of a Dag that is scheduled by events. Its tooltip lists the
  subscriptions of the Dag. For a Dag with more of them than one page of the REST API holds (50 by default),
  it lists the first page and says how many more there are.
* Event-triggered runs have their own run type, **Event Triggered**, in the run type filters and in the
  legend of the grid.

.. _events-retention:

Retention and configuration
---------------------------

Events are sent by systems outside Airflow, at a rate that Airflow does not control. The ``event`` table is
therefore bounded by a retention period, and the endpoint by the limits described in
:ref:`events-sending`. All options are in the :ref:`[events] <config:events>` section of the configuration:

.. code-block:: ini

    [events]
    retention_days = 30
    cleanup_interval = 3600.0
    cleanup_batch_size = 1000
    max_payload_size = 1048576
    max_events_per_minute_per_source = 600
    sweep_interval = 5.0

.. list-table::
   :header-rows: 1
   :widths: 36 14 50

   * - Option
     - Default
     - Meaning
   * - ``retention_days``
     - ``30``
     - Number of days an event is kept after Airflow received it. ``0`` or a negative value turns the
       retention sweep off.
   * - ``cleanup_interval``
     - ``3600.0``
     - Number of seconds between two retention sweeps. ``0`` or a negative value turns the retention sweep
       off.
   * - ``cleanup_batch_size``
     - ``1000``
     - Number of expired events that the sweep deletes per batch. It has to be greater than ``0``.
   * - ``max_payload_size``
     - ``1048576``
     - Largest ``payload`` of an event in bytes. A larger payload is rejected with ``413``.
   * - ``max_events_per_minute_per_source``
     - ``600``
     - Number of events an API server process accepts per minute for one source. Further events are rejected
       with ``429``. ``0`` turns the limit off.
   * - ``sweep_interval``
     - ``5.0``
     - Number of seconds between two runs of the scheduler sweep that resumes the tasks that
       :ref:`wait for an event <events-waiting-resume>`. ``0`` or a negative value turns that sweep off.

The scheduler runs the retention sweep every ``cleanup_interval`` seconds. The sweep deletes the events that
Airflow received more than ``retention_days`` days ago, ``cleanup_batch_size`` events at a time, and commits
after every batch, so a large backlog does not hold locks for the whole sweep. One sweep works for a few
seconds at most, so that it does not hold up the scheduler loop. While expired events are left, for example
after ``retention_days`` was lowered, the next sweep starts after a few seconds instead of after
``cleanup_interval``.

* Setting ``retention_days`` or ``cleanup_interval`` to ``0`` or a negative value turns the sweep off. The
  scheduler then never deletes events.
* While the sweep is on, ``cleanup_batch_size`` has to be greater than ``0``. With any other value the
  scheduler stops at startup with an ``AirflowConfigException``.
* Deleting an event also deletes its place in the queue of every Dag that has not started a run for it yet,
  and the link between the event and the runs it started. The runs stay, with their conf. Put what a run
  needs for a later rerun into its conf through the ``conf`` mapping of the subscription.
* Deleting an event does not undo what it did for a task that waited for it. The task keeps the copy of the
  event that it was resumed with, and its XCom. An event that is deleted before a task looked for it can no
  longer end the wait of that task.
* The ``event`` table is also known to :ref:`airflow db clean <cli-db-clean>`, which deletes events on
  demand, whether the sweep is on or off:

  .. code-block:: bash

      airflow db clean --tables event --clean-before-timestamp '2026-10-01 00:00:00+00:00'

* Airflow records each request to ``POST /api/v2/events`` in the :doc:`audit log </security/audit_logs>`
  under the name ``create_event``, with the ``source``, ``type``, ``dedup_key``, ``keys`` and ``occurred_at``
  of the request. The payload is not copied into the audit log, and neither are keys that are larger than
  16384 bytes, or that contain a value JSON cannot represent or not every supported database stores
  unchanged. Keys that a request is rejected for in another way, for example a value that is not a string,
  are copied. Retention of events does not remove these entries. They stay until the ``log`` table is
  cleaned.

Airflow reports six counters for events among its
:doc:`metrics </administration-and-deployment/logging-monitoring/metrics>`: ``event.received`` counts the
stored events, ``event.duplicate`` the repeated deliveries, ``event.triggered_dagruns`` the runs that events
started, ``event.expired`` the events that the retention sweep deleted, ``event.waits_resolved`` the waiting
tasks that the scheduler resumed with an event, and ``event.waits_timed_out`` the waiting tasks that it
resumed with a timeout error. The gauge ``ti.awaiting_event`` reports the task instances that are waiting
for an event, like the gauges of the other task states.

.. _events-listener:

Listening for events
--------------------

A :doc:`listener </administration-and-deployment/listeners>` can implement ``on_event_received`` to be told
about every event that Airflow stores:

.. code-block:: python

    from airflow.listeners import hookimpl


    @hookimpl
    def on_event_received(event):
        print(f"Event {event.id}: {event.type} from {event.source} with keys {event.keys}")

The hook receives an ``airflow.listeners.types.Event`` with the attributes ``id``, ``source``, ``type``,
``dedup_key``, ``keys``, ``payload``, ``occurred_at`` and ``received_at``.

* The hook is called once for every stored event. A repeated delivery does not call it.
* It is called in the process that stores the event, which for ``POST /api/v2/events`` is the API server,
  and it is called while the request is handled. A slow listener delays the response to the producer.
* An exception in the listener is logged. The event is stored and its runs are queued all the same.

.. _events-multi-team:

Multi-team deployments
----------------------

With :ref:`[core] multi_team <config:core__multi_team>` enabled, events are global in this release:

* An event belongs to no team. Sending events is not scoped to a team, a source or a type. Any caller who is
  allowed to create events can start runs of every Dag that subscribes to them, and resume every task that
  waits for them, in every team.
* Any caller who is allowed to read events can read every event, including its payload.
* Subscriptions, runs and task instances belong to a Dag, and so to the team of that Dag. Reading the
  subscriptions of a Dag, the events that started one of its runs, or what one of its task instances waits
  for, requires access to the Dag. The runs that an event started and the task instances that it resumed
  are listed only for the Dags the caller may read, and the metric ``event.triggered_dagruns`` carries the
  ``team_name`` of the Dag.

This is different from asset events, which are :ref:`filtered by team <multi-team-asset-event-filtering>`.
Give the permission to send events only to producers that every team trusts, and keep data that one team
must not see out of payloads. :doc:`/core-concepts/multi-team` describes the rest of the multi-team model.

Experimental status and planned additions
-----------------------------------------

Events are :ref:`experimental <experimental>`. Their REST endpoints, their classes in ``airflow.sdk``, their
configuration options and their database tables can change in a feature release without a deprecation
period.

This release has the following limits:

* ``POST /api/v2/events`` is the only way to send an event. The sender needs a token of the auth manager.
* A task waits for one event of one subscription. It cannot wait for any one of several subscriptions, or
  for several events at once.
* The events that a wait considers start at the ``run_after`` of the Dag run. This lower bound cannot be
  moved.
* A task that starts to wait looks through every stored event of its ``source`` and ``type`` received since
  ``run_after``, see :ref:`events-waiting-timing`.
* Tasks written with the Go, Java and TypeScript SDKs cannot wait for events.
* ``match`` compares for equality only.
* A Dag is scheduled by events, or by assets, or by time. The schedules cannot be combined.
* The rate limit is kept by each API server process on its own.
* Events are not scoped to a team.

The design of events covers more than this release ships. The following is planned and is not available
yet:

* cancelling a Dag run or a task when an event arrives;
* a receiver for webhooks, for senders that cannot call the REST API with an Airflow token;
* triggers that turn the messages of a queue into events;
* permissions for sending events by source and by team;
* matching on more than equality.

One name in this release exists for those additions and has no use yet: the subscription kind ``cancel`` in
the REST API, which no subscription has.
