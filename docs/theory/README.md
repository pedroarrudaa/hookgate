# Theory notes

Each note explains the computer science behind one part of hookgate: what problem it solves,
why the obvious solution fails, and why this one works. Each note ends with an experiment you
can run against the code.

| # | Note | Area | Status |
|---|---|---|---|
| 1 | Isolation and row locks: why the claim query needs `SKIP LOCKED` | Databases, concurrency | to write |
| 2 | Leases and fencing tokens | Distributed systems | to write |
| 3 | Backoff and jitter, with the arithmetic | Probability, series | to write |
| 4 | Message authentication with HMAC | Security, cryptography | to write |
| 5 | Delivery semantics: at-most, at-least, exactly once | Distributed systems | to write |
| 6 | Little's law and the throughput ceiling (with cycle 3) | Queueing theory | later |

---

## 1. Isolation and row locks

**Claim in the code:** `store.claim` never gives one delivery to two workers.

Questions the note must answer:
- What does PostgreSQL's MVCC show each transaction? What does READ COMMITTED guarantee, and
  what does it not?
- Without `FOR UPDATE`, why can two workers update the same row? Walk through the interleaving
  step by step, including what PostgreSQL re-checks when an `UPDATE` waits on a locked row.
- Why `SKIP LOCKED` rather than plain `FOR UPDATE`? Both prevent the duplicate; what does each
  cost under contention?
- Why is the lock held only during the claim and not during the HTTP call?

Experiment: delete the line `FOR UPDATE OF d SKIP LOCKED` from `hookgate/store.py` and run
`pytest -k never_claim`. It fails. Explain the failure, then restore the line.

References: PostgreSQL docs, "Transaction Isolation" and "The Locking Clause"; Kleppmann,
*Designing Data-Intensive Applications*, chapter 7.

## 2. Leases and fencing tokens

**Claim in the code:** a worker that lost its lease cannot change the row.

- Why does a crashed worker need a lease at all? What would happen with a plain "in progress"
  flag?
- How can a lease expire while its worker is still alive (process pause, network delay)?
- Why does checking "is my lease still valid?" before writing not solve it? (Hint: the check
  and the write are separate steps.)
- How does a fresh token per claim fix it, and why is the deadline taken from the database
  clock?
- Why does `complete` accept a result after the lease expired, if nobody claimed the row
  since?

Experiment: in `complete`, replace `lease_token = %s` with `%s IS NOT NULL` and run
`pytest -k fenced`. Describe the bad sequence of events the test catches.

References: Kleppmann, "How to do distributed locking" (2016); Gray and Cheriton, "Leases: an
efficient fault-tolerant mechanism for distributed file cache consistency" (1989).

## 3. Backoff and jitter

**Claim in the code:** default settings give up within three hours, and retries after an
outage are spread out.

- Derive the worst-case total wait for N attempts as a geometric series. Show that it is
  `base · (2^(N-1) − 1)` while the cap is not reached, and check it against
  `test_default_schedule_gives_up_within_three_hours`.
- With full jitter, the delay after attempt n is uniform on `[floor, c_n]`. What are its
  expected value and variance? What is the expected total time to give up?
- If k deliveries fail at the same moment, how many collide in the same second at their next
  retry, with and without jitter? (Model: k balls thrown into c_n bins.)
- Why a floor above zero?

Experiment: plot 10,000 samples of `Backoff().delay(n, rng)` for n = 1..8 and compare them
with your formulas.

References: Marc Brooker, "Exponential Backoff And Jitter", AWS Architecture Blog (2015).

## 4. Message authentication with HMAC

**Claim in the code:** only someone holding the secret can produce an accepted request, and a
captured request cannot be replayed later.

- Why HMAC and not `sha256(secret + body)`? (Length-extension attacks.)
- What does `hmac.compare_digest` protect against, and how could response timing leak a
  signature byte by byte?
- Why is the timestamp inside the signed content, and why reject timestamps from the future?
- Why are webhook ids containing `.` rejected? Build two different `(id, timestamp, body)`
  triples that produce the same signed bytes.
- How does accepting several secrets at once make rotation safe?

References: RFC 2104 (HMAC); Standard Webhooks specification.

## 5. Delivery semantics

- Define at-most-once, at-least-once and exactly-once delivery.
- Use the Two Generals problem to explain why hookgate cannot guarantee exactly-once delivery
  over HTTP alone.
- Why does it pick at-least-once, and what must a receiver do with `webhook-id` to process each
  event once?
- Where exactly in the code can a duplicate send happen? List every case.

References: Kleppmann, *DDIA*, chapters 8 and 11.
