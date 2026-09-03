# Wallet withdrawal service

Multi-tenant wallets for operators on a real money gaming platform. Go, MySQL.
A player withdraws; money eventually leaves via a payment provider that is slow,
times out, and can return 500 after it has already moved the money.

**Money must never be paid twice, and must never be lost.**

The database holds the balance, the provider holds the actual money, and no
transaction spans both. Every hard part of this system lives in that gap.

## The shape

Two processes, because the provider is slow and the player is waiting.

- **`cmd/api` reserves synchronously.** One local transaction: lock the player's
  row, check funds, write a hold, write the withdrawal, return `202 Accepted`.
  No network calls to anyone. The money is protected before the provider is ever
  contacted.
- **`cmd/worker` pays asynchronously.** Picks the withdrawal up afterwards, calls
  the provider, resolves the outcome. Retries live here, because the work is a
  durable row and not an in-flight HTTP request that dies with the connection.

## The invariants

- **Every table has `tenant_id`, and every query is scoped by it.**
  Tenant comes from the caller's credentials, never from the request body.
- **Balance is a ledger of immutable entries.** Integer minor units, never floats.
  Balance is derived with `SUM(amount)`. Never `UPDATE` a balance. Correct a
  mistake with a compensating entry, never by editing history.
- **Withdrawal states:** `pending -> submitting -> paid | failed | needs_review`.
  Every transition is a conditional `UPDATE ... WHERE status = 'x'` with
  rows-affected checked. Zero rows means someone else got there first: stop.
- **A timeout is UNKNOWN, not failed.** Unknown is a state you store, not a
  branch you resolve. Never release a hold or retry blind on an unknown outcome.
- **The provider idempotency key is stored on the row**, written before the call,
  and reused on every retry. Generating a fresh key on retry authorises a second
  payment.
- **Idempotency is a database constraint, not application logic.** Every boundary
  where a retry can happen needs a stable identifier and a constraint that
  refuses the second one.

## How we work here

- **Tests before implementation**, one thin slice at a time.
- **Real MySQL through Testcontainers** for anything asserting a constraint or a
  transaction boundary. You cannot test a unique index with a mock.
- **No ORM, no web framework.** `database/sql` and `net/http`. The SQL is the
  point of this exercise; hiding it hides the design.
- Errors are wrapped with context and returned, never logged-and-swallowed.
