# Security and trust boundaries

RustFlow runs the code you give it, as the user who starts the worker,
with that user's environment and permissions. It does not isolate tasks
from each other or from the host, and it has no user accounts. What it
does guard is the store: which results are accepted, who may change the
deployment, and which values may run code when they are read.

```mermaid
flowchart LR
    subgraph host["Worker host, your user"]
        w["rflow worker"] -->|"whole environment,<br>same user"| t["task process<br>(your code)"]
    end
    w <-->|"TLS, your login"| db[("Store")]
    w <--> art[("Artifact store")]
    cat["Catalog export<br>(static files)"]
    db -. export .-> cat
```

## What RustFlow does not do

- **No sandbox.** Each attempt is a Python process that imports your
  module and calls your function as the worker's user. The task can read
  and write whatever that user can, open network connections and start
  other processes.
- **No environment filtering.** A task process receives the whole
  environment of the worker that starts it, so a secret in the worker's
  environment is visible to every task that worker runs. Give a worker only
  the variables its tasks need, or run tasks with different secrets on
  different workers
  ([Run workers on a shared deployment](../guides/deploy/shared-deployment.md#which-worker-runs-which-task)).
- **No host hardening.** RustFlow does not drop privileges, restrict a
  task's network or lock down the files your tasks create. That is the job of
  the account, container or service manager that runs the worker.
- **No user accounts or tenants.** Anyone who can connect to the store as
  a given login can do what that login's database privileges allow.

## What you have to trust

| You trust | Because |
| --- | --- |
| The source files you run | `rflow run` imports them in each task process. `rflow plan` and `rflow run --check` read them without importing them. |
| Every host that runs a worker | It holds the store login and runs your code. |
| The store's login and the database server | Leases, acceptance and recovery are decided there, by the database's clock. |
| Whoever can write the artifact store | Task inputs are read from it. |

## Values that can run code

Decoding a pickle, or a value of a custom codec, can run arbitrary code.
RustFlow refuses a run whose tasks declare such a codec unless you opt in
with `--trust-codecs` (`trust_codecs=True` in the SDK); without it the
command stops with `TRUST_POLICY_FORBIDS_CODEC` and writes nothing. The
default codecs, such as JSON, decode data only.

## What the store protects

- **Accepted results do not change.** A result is accepted once, in one
  transaction, and a late answer from an attempt whose lease ended is
  refused. On PostgreSQL the deployment's guards are database triggers, so
  a login that is not the schema owner cannot remove them.
- **Owner and runtime logins are separate if you ask.** With `roles`
  turned on, the deployment keeps a read role and a runtime role. Workers,
  CI and dashboards can then connect with logins that may read and write
  rows but not change or drop the schema. It is off by default, and the
  owner login always keeps full control.
- **Connections verify the server.** A TCP connection to PostgreSQL uses
  TLS and verifies the certificate chain and the host name unless you
  write another `sslmode`; settings that would fall back to plaintext are
  refused. Ambient `PG*` variables are not read.
- **Passwords stay out of files and output.** A profile URL with a
  password is refused; the password comes from a file or an environment
  variable you name. RustFlow warns when a password file is readable by
  others, and never prints a password or the full URL.

A SQLite store is protected only by its file's permissions: anyone who
can write the file can change its contents.

## The catalog

A catalog export is a directory of static files that any web server can
serve. Reading it starts no RustFlow process and needs neither your code
nor the store. Publish it only where its readers may see what it
contains: the names of your runs, tasks and assets, and their lineage.

## Related

- [Trade-offs and when not to use RustFlow](trade-offs.md) puts these
  limits next to the others.
- [Pass values and store them](../guides/author/values.md) covers codecs.
- [Run workers on a shared deployment](../guides/deploy/shared-deployment.md#group-roles-owner-and-runtime-logins)
  sets up group roles and TLS.
- [Environment variables](../reference/environment.md) lists what
  RustFlow reads.
