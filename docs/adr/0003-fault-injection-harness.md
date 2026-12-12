# ADR-0003: The fault-injection harness measures from outside, with real faults

- **Status:** accepted
- **Date:** 2026-12-11

## Context

Cycle 2 builds a harness that sends webhooks through hookgate, injects one fault at a known
moment and counts what happened. Cycle 3 points the same harness at other PostgreSQL-backed
systems (DBOS, Absurd, Procrastinate, Hatchet), so its numbers have to mean the same thing for
all of them, and they have to survive a reader who assumes hookgate is measured kindly because
its author wrote the harness.

## Decision

**The harness lives outside the package.** It is the `harness/` folder, run as
`python -m harness`, and it never imports hookgate. It drives hookgate the way a user would: the
`hookgate` command, HTTP to ingest, signals to processes. It even signs webhooks with its own
dozen lines rather than hookgate's module; a test checks that the two agree. Each system gets a
small adapter (`harness/systems/`) that knows how to start it, start a worker and read its state.

**Faults are real and act on real processes.** `kill-worker` sends SIGKILL; `pause-worker` sends
SIGSTOP and, after the lease, SIGCONT. `restart-postgres` stops and starts the server's Docker
container. Two faults need a hand in the network, so the harness puts a small proxy in the
path: `partition` drops every byte between the workers and the receiver, and
`drop-after-commit` reads the PostgreSQL wire protocol and closes a connection right after the
server confirms a COMMIT, before the client hears of it. Nothing is mocked and no code path is
switched on for testing. The fault fires when the receiver gets its *n*-th request, with *n*
drawn from the seed, and the receiver holds requests from then on until the fault is in place,
so the worker always has work in flight when it is hit.

**The sender behaves like a real sender.** It retries on 5xx, 429 or no answer, with the same
webhook id, for up to 30 seconds. Without that, an event stored by a commit whose confirmation
was lost would count as never promised, and the system's deduplication would go untested.

**Measures come from outside the system.** Two witnesses only: the sender's list of
acknowledged events (a 2xx from ingest is the promise to deliver) and the receiver's count of
every request, recorded before it is answered. From them: acknowledged events that never
arrived, duplicate requests, recovery time and the time until the last request. What the system
says about itself (the state of a delivery, results it fenced out) is reported next to the
measures, to explain them, and never changes them. It is also asked one question: whether any
work is still pending. A run ends when the answer is no and the receiver has been quiet for two
seconds, because after a partition a retry can come long after the last request, and a fixed
quiet period would stop counting too early. That answer decides when to stop watching; it
cannot make a lost event look delivered.

**The harness measures; it does not judge.** It writes the raw timeline of every run (each
acknowledgement and each request received, in seconds since the run started), the date, the
command, the machine and the versions, and a summary table. There is no pass or fail: a
duplicate under a crash is what at-least-once delivery means, and the table should show how
many, not hide them behind a green tick. The tests of the harness check that it counts
correctly; hookgate's guarantees have their own tests.

## Alternatives considered

- **Assertions inside hookgate's test suite**, with mocked crashes. Fast, but they test the code
  paths the author thought of, and they cannot be pointed at another system.
- **Measuring through the system's own tables** (delivery states, attempt counts). Each system
  keeps different tables, and a system that lost work may not know it did. Used for diagnosis
  only.
- **An existing chaos tool** (Toxiproxy, Pumba, Jepsen). Killing and pausing a local process
  needs no tool. Toxiproxy cuts connections, but not at a chosen point of the PostgreSQL
  protocol, which `drop-after-commit` needs. Jepsen
  checks the consistency models of databases; counting webhooks does not need its weight.

## Consequences

- One harness for every system: a new system costs an adapter, not a new benchmark.
- A run takes as long as the faults it waits for: a lease, a partition, a database outage, and
  the retries that follow them.
- `restart-postgres` stops a real server. The harness only does it to a container it is named
  explicitly (`--postgres-container`), and that server should be kept for testing.
- Results carry their own evidence. A reader can recompute every number from `results.json`,
  and trace each duplicate to the worker logs kept next to it.
