# FerricStore Elixir SDK: guides

The Rust `ferricstore2` workflow server keeps Flows on disk, so that work is never lost when a process or machine crashes. This Elixir SDK lets an application
put work in, process it with durable queues and workflows, and query its state and history.

New here? Read the [quickstart](quickstart.md), then the [concepts](concepts.md). After that, go to the guide for your problem.

## Begin

  * [Quickstart](quickstart.md) - from nothing to a working queue and a first workflow, in ten minutes.
  * [Concepts](concepts.md) - Flow, type, state, partition, lease, tokens, attempts, priority.

## Do work

  * [Queues and workers](queues.md) - jobs that are one step: e-mails, thumbnails, imports.
  * [Workflows and states](workflow.md) - work with several steps, that waits or must go on after a crash.
  * [Check a workflow](check.md) - find mistakes in its code before it runs.
  * [Retries and errors](retries.md) - what to do when work fails, and how to make it safe to repeat.
  * [Payloads, values and attributes](data.md) - what to store with a Flow, large content, codecs.
  * [Children](children.md) - split work up and wait for all parts.
  * [Signals](signals.md) - wait for something from outside: a payment, a person, a device.
  * [Schedules](schedules.md) - every night, every five minutes, once next week.
  * [Limits, budgets and approvals](governance.md) - how many at once, how much money, who must agree, and what if the other side is down.
  * [Push subscriptions](push.md) - have the server send the work, for the lowest delay.
  * [Queries](queries.md) - find Flows by state, customer or time, and count them.
  * [History](history.md) - what happened to a Flow, going back to an earlier point, and S3 archive.
  * [Use cases](use-cases.md) - whole programs: an order, a model call, an import, devices, reminders.
  * [Web applications and serverless](web.md) - Phoenix and functions that live for one request.

## Keep data

  * [Key-value stores](key-value.md) - legacy key-value and Pub/Sub client helpers retained for semver compatibility (unsupported on `ferricstore2`).

## Connect

  * [The client and its modules](client.md) - which module for what, results, raw commands, administration.
  * [Transports and configuration](configuration.md) - addresses, sign-in, TLS, timeouts, connections, HTTP.
  * [An embedded node](embedded.md) - the server as a child process of your application.

## Run it

  * [Production](production.md) - a checklist, deploys without lost time, what to watch.
  * [Testing your application](testing.md) - handlers without a server, a real node in the test run, a clock that you move.
  * [Troubleshooting](troubleshooting.md) - by what you see.

## Server

This SDK targets the Rust **`ferricstore2`** (`~> 0.2.17`, tested against `v0.2.18`) workflow server. It runs either standalone (native TCP and HTTP/1.1 with TLS) or inside your application via [An embedded node](embedded.md), and provides Flows: queues, workflows, queries, schedules, children, forks, governance limits, budgets, approvals, push subscriptions, preferred states, worker heartbeat/pools, S3 Flow archive, zero-attempt worker drain/release, and temporary logins with automatic worker self-renewal.

## For those who work on the SDK

  * [Development](development.md) - checks, tests against `ferricstore2`, rules of the code.
  * [Benchmarks](benchmark.md) - how speed is measured.
