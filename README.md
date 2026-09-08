# A wallet that stays correct when the payment provider does not

## What this is

A small multi-tenant wallet and withdrawal service in Go, built to work through the
failure modes that actually matter in payments: a provider that is slow, times out,
and can fail *after* moving the money. It is a reference implementation with its
reasoning attached. The design is built in nine deliberate steps, every claim is backed
by a test against real MySQL and Kafka, and each test comes with a mutation that proves
it bites.

No framework, no ORM, no mocks where a constraint is the thing under test. The
invariants the code is held to are written down in `CLAUDE.md`.

**The through-line, in four sentences:**

1. **Reserve synchronously** in one local transaction, so the money is protected before
   anyone talks to the provider.
2. **Write the outbox message in that same transaction**, so there is no dual write.
3. **Pay asynchronously**, where retries are possible because the work is a durable
   row and not an in-flight HTTP request.
4. **A timeout is unknown, not failed.** Unknown is a state you store, not a branch you
   resolve.

## How it was built

In nine steps, one commit each. Two habits shaped it and are visible in the log. Each
step was reviewed against criteria stated *before* the code landed, and each one was
verified by breaking it on purpose, not only by watching it pass.

**Kafka is earned, not assumed.** The `withdrawals` table is the queue first. Kafka
arrives only when a second consumer appears that cannot poll the payment path's
hottest table. That is the moment the dual write appears, and the outbox answers it.

## What is in the repo

One commit per step, so `git log --oneline` reads as the decomposition.

```
CLAUDE.md                  the gap, the shape, six invariants, how the code is written
migrations/001-004         ledger_entries, withdrawals, players, outbox, key, dead letters
internal/ledger/           Balance and Record, and the duplicate refused
internal/withdrawal/       Reserve, Pay and Recovery, the whole state machine
internal/provider/         Client, and a fake that can take the money then fail
internal/api/              POST /withdrawals, plus the tenant-isolation tests,
                           because the tenant enters here
internal/outbox/           the message as a row, and the relay that moves it out
internal/broker/           Kafka behind outbox.Publisher, the only file that knows
internal/reconcile/        the provider file against our rows, raises and never fixes
internal/testdb/           one container per test package
cmd/api  cmd/worker        both halves wired, the worker pays, recovers and relays
```

**The schema was verified before anything was built on it.** A hold and a settlement
under one reference are both accepted. The same movement twice is refused with
`Duplicate entry 'op_1-wd_123-withdrawal_hold'`. Two tenants may reuse a reference and
a client idempotency key. `CHECK (amount > 0)` rejects a zero withdrawal.

**Every step has been verified by mutation, not just by passing.** Break the line
named, and a test says exactly this:

| Step | Break this | And it says |
|---|---|---|
| Reserve | delete the `FOR UPDATE` | `accepted 2, refused 0`, so 15,000 out of a 10,000 balance |
| Worker | let unknown release the hold | `status = failed, want submitting`, so the provider paid and the balance came back |
| Recovery | query by `withdrawal_id`, not `provider_key` | `outcome = failed, want paid`, the same loss through a different door |
| Tenant isolation | drop `tenant_id` from the idempotency lookup | `tenant b was handed wd_…, the withdrawal already reserved for tenant a` |
| Outbox | drop the row lock off the relay's read | `message 4 published 2 times by two relays sharing the table`, survivable unlike the rest |
| Kafka | remove the hash balancer from the writer | `one player's events landed on partitions 1 and 0; nothing orders them now` |
| Reconciliation | let reconciliation settle the `failed` case | `findings = [], want one "released, but the provider paid it"`, the discrepancy erased |

**Recovery.** Recovery asks the provider about the key stored on the row. If
the payment was made, the withdrawal is paid. If the provider has no record, the hold is
released and the withdrawal fails. If the question is still unanswerable, nothing
changes, until the row passes the escalation window and moves to `needs_review` with the
hold still on. A grace period keeps recovery off rows a live worker may still be
waiting on.

**Tenant isolation.** These tests went green on the first run with nothing
outside `_test.go` changed, which is the finding rather than a shortfall. Every query
was already scoped by tenant, so the tests collect what the schema's composite keys
paid for. Two mutations turn it red. With the idempotency lookup unscoped, operator B is
handed operator A's withdrawal with no error and no log line. With the balance sum
unscoped, a player spends an identically numbered player's money in another tenant
(`status = 202, want 422`).

**The outbox.** The withdrawals table stays the payment queue, and the outbox
exists because `withdrawal.paid` has to leave the service. The message is a row written
by the transaction that makes it true. `publish` takes a `*sql.Tx`, so the dual write
cannot come back by accident. The payload is an id and never a copy of the row, and an
unknown outcome announces nothing. The relay publishes with the rows locked and marks
them afterwards, which is deliberately the ordering that feels less safe, because it
repeats messages rather than losing them. **At-least-once is the guarantee, not a
defect**, and it is what makes the unique index, the conditional claim and the stored
provider key load-bearing rather than defensive.

**Kafka.** `internal/broker` implements `outbox.Publisher`, `cmd/worker`
chooses it when `WALLET_BROKERS` is set, and the relay was not touched. Three decisions
are explicit. The partition key is a column on the outbox row set by the producer
(tenant and player, so one player's events stay in order). Acknowledgement is
`RequireAll`, because a leader-only ack can be lost in a failover on a row already marked
published. Topics are provisioned rather than auto-created. **A real bug surfaced while
wiring it.** `kafka-go` writes round-robin by default, so the key was decorative and the
ordering silently gone. `Murmur2Balancer` fixes it and matches the Java client. A default
that is quietly wrong is worse than a setting that is missing, because missing does not
compile.

**The backstop.** Two mechanisms share one idea, that every automatic process
needs a terminal state a person owns. Reconciliation is the only part of the design that
starts from the provider's side, so it is the only thing that can find money nobody here
has a record of. Exactly one finding resolves itself (the provider file confirming a row
left in `submitting` or `needs_review`, through the same `Settle` that recovery uses).
**Everything else is raised and nothing is touched**, because a system that silently
makes its own accounts agree destroys the evidence. On the relay, an attempt cap records
the reason, so one unpublishable message stops blocking the ones behind it. `failed_at`
means stop blocking, never delete, and `Replay` takes a batch. The second real bug of the
build had the same silent shape as the first. MySQL assigns a SET list left to right and
later expressions see the new values, so `attempts = attempts + 1` before
`failed_at = IF(attempts + 1 >= ?…)` set rows aside one attempt early.

**Settlement.** A confirmed payment writes nothing to the ledger. The hold was the
debit, so settling is a status change only. Separating available from settled balance
would need two accounts and double-entry.

## The nine steps, which are also the reading order

Each row is one commit. Read them in order and the design assembles itself, because
each step is caused by the one before it.

| Step | What it proves |
|---|---|
| `CLAUDE.md`, structure, schema | The constraints exist before the code does |
| Ledger package + Testcontainers | The unique index refuses the duplicate, *the* test |
| `POST /withdrawals`: `FOR UPDATE`, hold, 202 | Check-then-act is safe only under a lock |
| Worker + fake provider, three outcomes | Timeout stays `submitting`, hold retained |
| Recovery from a `submitting` row | Unknown is a state, not a branch |
| Multi-tenant isolation test | Two tenants, no leakage |
| Outbox + relay | The dual write, and at-least-once as a guarantee |
| Kafka via Testcontainers, `withdrawal.paid` | The interface held, and the key is the ordering |
| Reconciliation, DLQ + replay | The backstop, what may be fixed and what may only be raised |

If you only read three, read **the ledger, the worker and reconciliation**. They cover idempotency, the unknown state,
and the refusal to make the accounts agree by themselves.

## Where it could go next

The build is complete and the suite is green. The obvious next pieces, none of them
started, are a consumer on the other side of `withdrawal.paid`, an attempt cap and
backoff on the payment path itself rather than only on the relay, per-tenant fairness in
the worker's claim so one operator's backlog cannot starve another's, and pruning of
published outbox rows, which the table needs before it is left running for a month.

## Running it

Everything is driven by `go test ./...`. Docker must be running. Every test that asserts
a constraint or a transaction boundary uses a real MySQL, because **you cannot test a
database constraint with a mock**. A mocked repository proves nothing about a unique
index.

```
docker pull mysql:8
docker pull testcontainers/ryuk:0.14.0
docker pull confluentinc/confluent-local:7.5.0
go test ./...
```

- **Go 1.25 or newer** is required by `testcontainers-go` v0.44.0.
- **`internal/broker` is the slow package.** It runs two containers in about 60 seconds,
  and `confluentinc/confluent-local` is a 1 GB image.
  `go test ./internal/ledger/ ./internal/withdrawal/` is the interesting subset and
  needs only MySQL.
- **On Windows, the Docker host is pinned in `internal/testdb`.** Running test packages
  in parallel can make testcontainers' host discovery race and fail with a misleading
  "rootless Docker is not supported". `PinDockerHost` names the npipe when `DOCKER_HOST`
  is unset. If it ever reappears, `go test -p 1 ./...` runs the packages one at a time.
- **The DSN needs `parseTime=true`.** The schema stores `DATETIME(6)`, and the driver
  hands those back as bytes otherwise. This applies to `WALLET_DSN` as much as to the
  test container.
- **Running the services.** `cmd/api` and `cmd/worker` both need `WALLET_DSN`. The
  worker publishes to stdout unless `WALLET_BROKERS` is set, in which case it publishes
  to Kafka. Built with MySQL 8, `database/sql` and `net/http`, no ORM and no framework.

## License

MIT, see [LICENSE](LICENSE).
