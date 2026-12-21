# Bug log

Append-only. Add an entry before fixing a failed test, invariant check, run, or anything that behaved unexpectedly. Fill symptom and how it was found immediately. Fill root cause and the fix commit once resolved. Do not delete or rewrite old entries; mark them resolved. Also log design surprises, not only crashes.

## Template

## BUG-NNN: <short title>
- Date / milestone:
- Symptom:
- How it was found:
- Root cause:
- Fix: (commit hash)
- Invariant protected: I1-I6 or none
- What I learned:
- Status: open / resolved

## BUG-001: self-transfer mints money
- Date / milestone: 2026-12-21 / day 1
- Symptom: A transfer whose payer and payee are the same account increases that balance by the transfer amount, so the shard total grows. In the failing case the total went from 40000 to 40280 cents on a 280-cent self-transfer of acct-000047.
- How it was found: `go test -race ./internal/exec`, TestApplyRandomTransfersConserveMoney, operation 45.
- Root cause: The credit was stored from the pre-debit balance. When payer and payee are the same account, that write replaces the balance with original+amount.
- Fix: 4515bd5372d12a67885ef74f2fe3f647c53f9dd0
- Invariant protected: I2
- What I learned:
- Status: resolved
