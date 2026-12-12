# ADR-0004: Other systems run in their own environments, under the same contract

- **Status:** accepted
- **Date:** 2026-12-12

## Context

Cycle 3 points the harness (ADR-0003) at other systems built on PostgreSQL: Procrastinate,
DBOS, Absurd and Hatchet. They differ in what they are (a task queue, durable workflows, a
workflow engine with its own server), in how a job gets in, and in how work held by a dead
worker comes back. A comparison is only fair if each system is set up the way its own
documentation recommends, does the same job as hookgate, and meets the same faults at the same
point of the same workload.

## Decision

**Each system runs in its own Python environment.** The code a system runs under the harness
lives in `harness/apps/<system>/`: an ingest app, the worker's tasks, and a `requirements.txt`
that pins the system's version. `python -m harness --system <name> --prepare` builds a virtual
environment there, and the harness builds it on first use and again when the pins change. The
harness never imports a system it measures, and hookgate never depends on one. The app code
follows the system's documentation and links to the page it follows.

**Every system gets the same ingest contract.** A small HTTP app checks the Standard Webhooks
signature, keeps the webhook id, and answers 2xx only once the work is committed in
PostgreSQL. A sender's retry with the same id is acknowledged without creating more work. Where
the system has a way to do that which still holds after the work has run, the app uses it.
Procrastinate's `queueing_lock` only holds while a job waits, so its app inserts the webhook id
into a table and defers the job in the same transaction, on its own connection, which
Procrastinate supports for this purpose.

**Workers run under a supervisor.** Some systems are designed to exit when they lose the
database and be restarted by whatever runs them. The harness restarts any worker that exits on
its own, after 0.5 s and under the same name, as systemd or Kubernetes would, and counts the
restarts in the results. Without it, that design would show up as lost work. A worker the
fault kills is restarted at once and not counted. Signals go to the worker's whole process
group, so a worker that runs a helper process is stopped, paused and killed with it.

**Recovery gets the same budget where the system allows it.** hookgate's lease is 8 s in the
harness. Each system's own timeout for giving up on a silent worker is set as close to 8 s as
the system allows, and the results list the values used next to the system's defaults. For
Procrastinate: a job counts as stalled after 8 s without its worker's heartbeat, the heartbeat
every 2 s, and a periodic task checks for stalled jobs every second. Its defaults are 30 s and
10 s, and it has no check at all until the user adds one: its documentation gives the periodic
task to write. A system that cannot be set to 8 s is run with the nearest value it accepts, and
the results say so.

**The sender keeps a fixed rate, 50 webhooks a second by default.** The fault fires at the
receiver's *n*-th request. Sent as fast as ingest answers, the 200 webhooks of a run were all
acknowledged before that request when the system delivered more slowly than hookgate did, so
the fault never met ingest at all. At a fixed rate below what any of the systems can take, the
fault lands at the same point of the same workload whichever system is measured.
`--rate 0` restores the old sender, which the cycle 2 results were measured with.

## Alternatives considered

- **Each system in a container.** Closer to production for Hatchet, which needs its own server
  anyway, but heavier for the Python libraries, and it adds a network layer between the
  harness's signals and the processes. The harness may start containers for systems that
  require them; it does not for the rest.
- **Each system's defaults, untouched.** That compares 30 s against 8 s and says nothing about
  the mechanisms. The defaults are reported, and a run with them is one flag away.
- **Firing the fault at a fixed time instead of at the *n*-th request.** A fixed time can fall
  where a slow system has nothing in flight. Firing at a request the receiver holds guarantees
  work in flight; the fixed rate makes that point the same for everyone.

## Consequences

- The app for each system is code written here, so it can be wrong in ways that flatter
  hookgate. It is kept small, follows each system's documentation with a link, was checked
  against the system's source, and the maintainers of each system are the right people to
  review it.
- A system that misses events or sends duplicates is reported with its setup and logs, and
  an upstream issue is filed only with a minimal reproduction, after misconfiguration has been
  ruled out.
- At 50 webhooks a second no system is near its limit, so these runs say nothing about
  throughput. That is measured separately.
