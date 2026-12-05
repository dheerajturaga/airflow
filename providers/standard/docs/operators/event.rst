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



.. _howto/operator:WaitForEventOperator:

WaitForEventOperator
====================

Use the :class:`~airflow.providers.standard.operators.event.WaitForEventOperator` to make a task wait
until Airflow receives an :ref:`event <apache-airflow:events>`: a message that a producer outside
Airflow sends to say that something happened, such as a finished export or a completed check suite.

The task waits in the ``awaiting_event`` state. It holds no worker slot and no trigger, so a wait of
several hours or days costs nothing while nothing arrives. When a matching event is stored, the
scheduler resumes the task, and the task succeeds with the event as its return value.

.. note::

    Waiting for events requires **Apache Airflow 3.5+**. On older versions the operator and the
    decorator cannot be imported.

Waiting for an event
--------------------

Describe the events to wait for with an :class:`~airflow.sdk.EventSubscription`: the ``source`` and
``type`` of the event, and in ``match`` the correlation keys it must carry. Every ``match`` entry has to
equal the event's key of the same name; a key that is not listed can have any value.

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_wait_for_event.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_wait_for_event]
    :end-before: [END howto_operator_wait_for_event]

The task above resumes when a producer sends an event like the following one to
``POST /api/v2/events`` (see :ref:`apache-airflow:events-sending`):

.. code-block:: json

    {
      "source": "warehouse",
      "type": "export.finished",
      "keys": {"dataset": "orders"},
      "payload": {"location": "s3://exports/orders/2026-11-30.parquet"}
    }

A subscription that a task waits on cannot have a ``conf`` mapping. ``conf`` fills the conf of the run
that a subscription used as a Dag ``schedule`` starts, and a wait starts no run.

``subscription`` and ``timeout`` are not templated. A ``match`` value is compared as it is written, so a
task with ``match={"date": "{{ ds }}"}`` waits for an event whose ``date`` key is the text ``{{ ds }}``.
To wait for a value that belongs to the run, use ``FromRun``
(see :ref:`howto/operator:WaitForEventOperator:from-run`).

What the task receives
----------------------

The operator returns the event that ended the wait, so it is the task's XCom. It is a dict with the
following keys:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Key
     - Value
   * - ``id``
     - The identifier of the stored event.
   * - ``source``, ``type``
     - The source and type of the event, as in the subscription.
   * - ``keys``
     - The correlation keys of the event, a dict of strings.
   * - ``payload``
     - The JSON object that the producer sent with the event.
   * - ``occurred_at``
     - When the source says it happened, as a ``datetime``, or ``None`` when the producer did not say.
   * - ``received_at``
     - When Airflow stored the event, as a ``datetime``.

A downstream task reads it like any other XCom:

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_wait_for_event.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_wait_for_event_result]
    :end-before: [END howto_operator_wait_for_event_result]

The whole event, with its payload, is stored on the waiting task instance and again in the XCom. The size
of a payload is limited by
:ref:`[events] max_payload_size <apache-airflow:config:events__max_payload_size>`. The content of an event
comes from outside Airflow: treat ``keys`` and ``payload`` as untrusted input, and do not build shell
commands or SQL statements from them.

.. note::

    The event a wait returns is a dict (``event["payload"]``). The elements of ``triggering_events``, which
    hold the event that started an event-triggered run, are objects (``event.payload``).

.. _howto/decorator:wait_for_event:

Running a function when the event arrives
-----------------------------------------

The ``@task.wait_for_event`` decorator waits in the same way and then calls the decorated function. The
function receives the event as the keyword argument ``event``, and its return value is the task's XCom
instead of the event.

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_wait_for_event.py
    :language: python
    :dedent: 4
    :start-after: [START howto_decorator_wait_for_event]
    :end-before: [END howto_decorator_wait_for_event]

The function runs once, after the wait. Nothing of it runs before the event arrived, and it does not run
when the wait times out. It can take other arguments and context variables like a ``@task`` function does;
only ``event`` cannot be passed in the call. A function that has no ``event`` argument is called without
the event.

The function cannot ask a person for input with
:func:`~airflow.providers.standard.operators.hitl.request_input`: the call raises ``TypeError`` and the
task fails. To wait for an event and then ask, call ``request_input()`` in a ``@task`` downstream of the
waiting task.

.. _howto/operator:WaitForEventOperator:from-run:

Matching the run with ``FromRun``
---------------------------------

A run often has to wait for an event about the same thing the run is about: the pull request it builds,
the order it ships. Put :class:`~airflow.sdk.FromRun` in ``match`` to compare an event key against an
entry of the conf of the task's Dag run:

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_wait_for_event.py
    :language: python
    :start-after: [START howto_operator_wait_for_event_from_run]
    :end-before: [END howto_operator_wait_for_event_from_run]

Here the event that starts the run fills ``pr_number`` in the run conf, and ``wait_for_checks`` waits for
the ``check_suite.completed`` event of that pull request only. Runs of the same Dag for other pull requests
wait for their own events.

* The conf entry is read when the task starts to wait. It is read as data; nothing is rendered.
* Event keys are strings. A conf entry that is a string is compared as it is, and an integer is compared
  as its decimal text, so ``42`` matches the key ``"42"``.
* The task fails with a ``ValueError`` instead of waiting when the run conf has no such entry, or the entry
  is neither a string nor an integer. It fails in the same way when no event can carry the resulting
  ``match`` as its keys, for example because the conf entry is larger than the 16384 bytes allowed for the
  keys of an event.
* A run that no event started can wait in the same way: pass the entries when you trigger it, for example
  ``{"pr_number": "42"}`` as the conf of a manual run.

Which event ends the wait
-------------------------

A wait is ended by the earliest event, by the time Airflow received it, that has the ``source`` and
``type`` of the subscription, carries the keys in ``match``, and was received after the ``run_after`` of
the task's Dag run.

* **The event may arrive before the task starts to wait.** An event that was received after the run's
  ``run_after`` but before the task reached the wait still counts, and the task then resumes at once. A
  slow start of the run or of an upstream task does not lose the event.
* **Events from before the run do not count.** ``run_after`` is the time the run was due: for a manual
  run the time it was triggered for, and for an event-triggered run the time its triggering event was
  received, so the event that started a run never ends a wait in that run.
* **A retried or cleared task finds the same event again.** A new try starts from ``run_after`` again and
  does not wait for a second event.
* **Events are not consumed.** One event can end the waits of many tasks, in the same run or in different
  runs. Each wait is ended by one event.

When the task starts to wait, Airflow looks through the stored events of the ``source`` and ``type`` that
were received since ``run_after``. That takes longer the more of those events there are, so a run that is
dated far back, such as a backfill run, starts to wait slowly on a ``source`` and ``type`` with many events.
See :ref:`apache-airflow:events-waiting-timing`.

The scheduler looks for new events every
:ref:`[events] sweep_interval <apache-airflow:config:events__sweep_interval>` seconds (5 by default), so a
waiting task resumes a few seconds after its event was stored.

Timeout
-------

``timeout`` is how long the task waits, counted from the moment it starts to wait. When it passes without
a matching event, the task fails with :class:`~airflow.sdk.exceptions.EventTimeoutError`. This is an
ordinary task failure: ``retries``, ``on_failure_callback`` and listeners apply, and a retry waits again
for the full ``timeout``.

A wait times out only after the scheduler has read the stored events of its ``source`` and ``type``, which
it does every ``sweep_interval`` seconds. With a higher ``sweep_interval``, after a scheduler restart, and
while the scheduler is behind on those events, the task therefore fails later than ``timeout``, by up to 5
minutes. See :ref:`apache-airflow:events-waiting-resume`.

Without ``timeout`` the task waits until a matching event arrives or the task is marked or cleared by a
user. ``execution_timeout`` does not limit the time a task spends waiting.

Waiting in a custom operator
----------------------------

``WaitForEventOperator`` and ``@task.wait_for_event`` are built on
:meth:`BaseOperator.wait_for_event() <airflow.sdk.BaseOperator.wait_for_event>`, which any operator can
call from ``execute`` to wait for an event and continue in another method. See
:ref:`apache-airflow:events-waiting-custom-operator` for an example, and :ref:`apache-airflow:events-waiting`
for how waits behave in the scheduler, in ``dag.test()`` and in the REST API.
