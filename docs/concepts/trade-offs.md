# Trade-offs and when not to use RustFlow

Every orchestrator makes choices. This page lists the ones RustFlow made,
what each costs you, and the situations where another tool is the better
choice. Some are permanent design decisions; others are the state of an
Alpha Preview and are marked as such.

## Design choices and what they cost

### No always-on service

RustFlow has no scheduler daemon and no server. Something you already run,
such as cron, a systemd timer, CI or a cloud scheduler, starts
`rflow run --target T`, which does the due work and exits.

- **You gain:** nothing to deploy, secure, upgrade or keep alive; no cost
  while idle; it fits serverless and batch compute.
- **You pay:** a schedule is only as punctual as the command that wakes it.
  If cron runs every five minutes, a tick can start up to five minutes
  late. Nothing reacts to an event within a second unless a long-running
  `rflow worker` is up, and then you do operate a process.

### No live web UI

You look at state with `rflow` commands that print JSON, and with a static
catalog that you export and serve as files.

- **You gain:** no web application to expose or authenticate, and state
  that can be read without your code.
- **You pay:** no buttons. Starting, cancelling and resolving are commands.
  The catalog shows what was true when it was exported. Output is JSON on
  one line, which suits scripts better than eyes; pipe it through
  `python -m json.tool`.

### A task is a separate Python process

Every attempt starts a fresh interpreter, imports your module and runs one
function.

- **You gain:** isolation. A task cannot leak memory or state into the
  next, and a crash takes down one attempt.
- **You pay:** about 35 ms of interpreter start per attempt, plus your own
  imports ([Performance](performance.md)). Thousands of tiny tasks are
  slower than a loop in one task. Tasks share nothing in memory; they pass
  values through the store.

### The graph is known before the run

RustFlow reads the tasks and their dependencies from your source without
running it. Fan-out over keys and partitions is declared, not discovered
by running code.

- **You gain:** a run can be checked, planned, reviewed and resumed
  exactly, because its shape does not depend on what ran.
- **You pay:** you cannot create tasks in a `for` loop at run time or
  branch on a value to invent new ones. Put that logic inside a task, or
  use declared fan-out.

### Uncertain work waits for a decision

An attempt that started and never reported back is held, not retried.

- **You gain:** no duplicate emails, charges or loads after a crash.
- **You pay:** a run can sit `blocked` until someone resolves the hold. For
  tasks that are safe to repeat, say so with `loss_policy="retry_safe"`, or
  write a recovery rule, and nobody is woken.

### You bring the compute

RustFlow does not start machines, containers or pods. A worker runs where
you start it, and you choose which tasks each worker may take.

- **You gain:** it works with whatever you have, and it has no cloud
  permissions to grant.
- **You pay:** autoscaling, images and isolation between tasks' machines
  are yours to build.

### No connector library

There are no ready-made operators for warehouses, clouds or SaaS tools. A
task is your Python code with the packages you install.

- **You gain:** no plugin versions to match, and nothing between you and
  the client library.
- **You pay:** you write the call to your warehouse yourself.

### It trusts its operator

RustFlow runs the code you give it with your permissions. It is not a
sandbox, has no user accounts and no multi-tenant separation. Access
control is what the database and the file system give you, plus optional
PostgreSQL roles that separate workers from owners.

## Limits of the Alpha Preview

These are true today and expected to change:

- **No supported release.** Interfaces and stored formats can change
  between builds, with no upgrade path. Do not put data you cannot
  recreate behind it.
- **Linux only**, x86-64 and ARM64, glibc 2.28 or newer, CPython 3.11 to
  3.14. The ARM64 build has been run under emulation, not yet on ARM64
  hardware. See [Install](../learn/install.md).
- **Build it yourself.** No package is published on PyPI yet, and there
  are no prebuilt downloads. You build the wheel from source.
- **Some features do not combine yet.** A few features still run on an
  earlier implementation and are refused together with newer ones, with a
  named diagnostic. [Feature status](../reference/feature-status.md) lists
  each feature's state.
- **Small community.** There is no ecosystem of examples, answers and
  integrations to lean on yet.

## Choose something else when

| You need | Why RustFlow is the wrong tool |
| --- | --- |
| A managed service, with someone else on call | It is a package you operate. |
| A web UI where people click to run and retry | It has commands and a read-only catalog. |
| Reaction to events in under a second | It wakes when something runs the command, or by polling. |
| Hundreds of integrations out of the box | It has none. |
| Graphs that are built while they run | Its graph is fixed before the run. |
| Windows or macOS | Linux only. |
| A stable, supported version this quarter | It is an Alpha Preview. |
| Streaming, record by record | It runs batch tasks. |

If none of these rules it out, the strengths are on
[Why RustFlow](../learn/why.md), and [What RustFlow guarantees](guarantees.md)
says exactly what you can rely on.
