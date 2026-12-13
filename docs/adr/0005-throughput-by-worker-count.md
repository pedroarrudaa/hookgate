# ADR-0005: Throughput by worker count, measured by draining a backlog

- Status: accepted
- Date: 2026-12-13

## Context

Cycle 3 compares hookgate with Procrastinate, DBOS, Absurd and Hatchet. The fault runs
([ADR-0004](0004-other-systems-under-the-harness.md)) send 50 webhooks a second, far below what
any of them can take, so they say nothing about how fast each system delivers, or how that
changes with more workers. That needs its own measurement, on the same machine, with the same
apps and the same receiver.

Three things can make such a number wrong. The workers' start-up time (DBOS takes about 1.5 s
on the measurement machine) can count as delivery time. Ingest can limit what the workers get
to do. And the harness's own sender and receiver, plain Python, can be slower than the systems,
so the number is the instrument's limit, not the system's.

## Decision

**A drain, not a stream.** With no worker running, ingest accepts a backlog of webhooks (5,000
by default), sent by 8 threads. Then *n* workers start at once (1, 2, 4 and 8 by default, each
running up to 8 deliveries at a time), and the receiver records when each event first arrives.
Ingest is out of the measurement: everything is stored before the first worker starts.

**Throughput is read from the middle of the drain:** the events between the 10th and the 90th
percentile of first arrivals, divided by the time between them. That leaves out the workers'
start-up and the last stragglers. The time from the workers' start to the first and the last
arrival is kept as well, and every arrival is in the raw data.

**One warm-up webhook first.** Before the backlog, one worker delivers one webhook and is
stopped. It shows that the whole path works (Hatchet loses triggers for a workflow it does not
know yet) and warms what is warmed once per process.

**The instrument is measured on its own.** `--calibrate` replaces the system with 1, 2, 4 and
8 client processes of 8 threads each, which post straight to the receiver as fast as it
answers. The rate it reaches with *n* clients is the ceiling for *n* workers, and is published
next to the systems' numbers.

**The receiver keeps connections open in this mode** (HTTP/1.1 keep-alive), as most real
receivers do, and every app reuses one HTTP client per worker. A connection per request would
measure connection setup. The fault runs keep the receiver they were measured with.

**Each point is run 5 times**, each on a fresh database (and, for Hatchet, a fresh engine), and
reported as median, minimum and maximum.

## Alternatives considered

- **Latency at a fixed rate only.** It shows when a system falls behind, but not by how much
  it could go faster. It is measured too, separately, for p50 and p99 latency.
- **Measuring from the workers' start to the last arrival.** Simple, but it charges the
  workers' start-up time to throughput: about 1.5 s for DBOS against a drain of a few seconds.
  It is reported, not used as the throughput.
- **A load generator outside Python (wrk, k6) and a faster receiver.** A higher ceiling, but a
  second tool to install and pin. The calibration shows whether the Python one is in the way;
  if a system ever comes near it, the receiver is replaced.

## Consequences

- Everything runs on one machine: PostgreSQL in Docker, the workers, the receiver. The numbers
  compare systems with each other on that machine; they are not production capacity.
- A drain measures the delivery path with work always waiting. A system that is fast only when
  work is waiting (one that polls in batches) looks better here than at a low rate; the
  latency measurement covers that case.
- More workers also means more connections to PostgreSQL, and every system's ingest stays idle
  during the drain, so this says nothing about ingest and delivery competing for the database.
