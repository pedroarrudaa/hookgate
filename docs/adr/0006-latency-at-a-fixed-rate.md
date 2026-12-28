# ADR-0006: Latency at a fixed rate, counted from when a webhook was due

- Status: accepted
- Date: 2026-12-28

## Context

[ADR-0005](0005-throughput-by-worker-count.md) measures how fast each system drains a backlog,
with work always waiting. A webhook gateway spends most of its life the other way round: little
is waiting, and what matters is how long one webhook takes to arrive. A system that polls its
queue can be fast in a drain and still add its polling interval to every quiet delivery.

Latency is easy to measure wrongly. A sender that waits for each answer before it sends the next
webhook slows down with the system it measures, so the waits it should report never happen
(often called coordinated omission). Webhooks sent at an even gap can keep step with a worker
that polls at a fixed interval, and always meet it at the same point of its wait. And a rate
above what a system can take has no latency to report: the queue, and with it every wait, grows
for as long as the run lasts.

## Decision

**The sending times are fixed before the run.** For a rate and a time, the moments are drawn
uniformly over the time from a seed and sorted, which is how webhooks from independent senders
arrive. The same rate and run number give every system the same moments. 32 threads send them,
in a process of their own, so a slow answer does not hold back the webhooks behind it.

**Latency runs from the moment a webhook was due to its first arrival at the receiver.** If all
32 threads are waiting for answers, the next webhook goes out late, and that wait counts. The
time ingest takes to answer is reported on its own.

**Two rates, 50 and 200 a second, with 1 and 4 workers.** 50 is below what one worker of every
system delivers in ADR-0005 (DBOS is the slowest, at 60). 200 is below what four workers of every
system deliver (DBOS again, 263), and above what one DBOS worker can. Every ingest accepted more
than 500 a second in the drains.

**A run that fell behind is marked.** When the last webhook was due, if more than one second of
webhooks was accepted and had not arrived, the run is counted as having fallen behind, and its
latency says how long the run was, not how fast the system is.

**p50 and p99 are measured values** (nearest rank), read per run. A run sends for 30 s, so its
p99 rests on at least 1,500 webhooks. A webhook that never arrived counts as infinitely late.
Each point is run 3 times, each on a fresh database, and reported as the median of the runs with
the lowest and the highest.

**The instrument is measured on its own.** `--calibrate` sends the same moments straight to the
receiver. What it shows is in every system's latency too.

## Alternatives considered

- **Latency from ingest's answer to the arrival.** It leaves ingest out, so a system could look
  fast by answering late. The raw data has every moment, so it can still be worked out.
- **A rate set as a share of each system's own throughput.** It compares systems at the same
  load relative to what they can take, but at different rates, which is not what someone
  choosing between them for a given traffic needs.
- **Percentiles over all runs of a point together.** More webhooks behind the p99, but one bad
  run would then set it with nothing to show that it was one run.

## Consequences

- The polling interval is part of the result. hookgate, DBOS and Absurd poll every 0.1 s in the
  harness, a setting chosen for the fault runs and kept for all measurements; each one's default
  is longer. The results say so next to the numbers.
- Everything runs on one machine, without a network between the parts. The numbers compare the
  systems there; a real network adds its own time to each.
- 30 s says nothing about what happens over hours, as tables grow and PostgreSQL vacuums them.
