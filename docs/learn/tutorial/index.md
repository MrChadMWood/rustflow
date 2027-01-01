# Tutorial

This tutorial builds one small pipeline, step by step, from a single Python
file to a scheduled project that several workers share. Each step takes five
to ten minutes and adds one idea. Every command on these pages is run, with
the output shown, each time RustFlow is built.

You will work on an orders export: read it, total the paid orders and write a
report.

```mermaid
flowchart LR
    read_orders --> paid_total --> report
```

## The steps

| Step | You learn to |
| --- | --- |
| [1. Your first flow](first-flow.md) | write tasks in a Python file and run them |
| [2. Stop and continue](stop-and-continue.md) | finish a run that stopped, without repeating finished work |
| [3. Pass values between tasks](values.md) | hand Python objects from one task to the next |
| [4. When a task fails](failure.md) | read a failure, fix its cause and rerun only what failed |
| [5. When a runner disappears](held.md) | decide what happens to a task whose outcome nobody saw |
| [6. Describe your data](assets.md) | name the data a task produces and check it |
| [7. Make it a project](project.md) | keep flows and settings in one directory, and apply them |
| [8. Run it on a schedule](schedule.md) | start runs at set times with one scheduled command |
| [9. Backfill past dates](backfill.md) | split the data by day and fill in a range of days |
| [10. Share the work](shared.md) | move to PostgreSQL and run the tasks on two workers |
| [11. See what happened](observe.md) | list runs, inspect one and browse a catalog |

Steps 1 to 9 and step 11 need only the installed `rflow` package. Step 10
also needs a PostgreSQL server; it shows how to start a throwaway one.

## Before you start

[Install RustFlow](../install.md) into a virtual environment and activate
it. Then make a new, empty directory and work there for the whole tutorial:

```sh
mkdir orders-tutorial
cd orders-tutorial
```

<!-- lane: skip the version differs with every build -->
```sh
rflow --version
```

## How to read the output

`rflow` prints JSON, on one line, so that scripts can read it. These pages
show it indented, and leave out the fields a step does not talk about. Where
a value differs from machine to machine, such as a generated run name, the
page shows `…`.

To read a command's output the same way, pipe it through Python:

<!-- lane: skip an example of formatting; the database does not exist yet -->
```sh
rflow inspect --db run.sqlite | python -m json.tool
```

When you are ready, start with [1. Your first flow](first-flow.md).
