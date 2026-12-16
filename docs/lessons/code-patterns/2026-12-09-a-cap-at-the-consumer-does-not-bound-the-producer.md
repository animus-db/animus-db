# A cap at the consumer does not bound the producer; a self-describing result avoids a wire gate (2026-12-09, D-6).

**A byte cap enforced where results are consumed does not bound what the
producer materialized.** The `Query`/`Scan` 1 MiB page cap lived in the
coordinator, after the per-tablet RPC returned, and the audit note said "one
round trip can fetch more than a page". It was worse: `StorageEngine::scan` has
no limit parameter, so even a row-`limit`ed scan read the tablet's whole
sub-range into a `Vec` before `limit` was applied. When auditing a bound, read
down to the first allocation, not up to the first check. Bound the producer
with a lazy, windowed walk (`ScanWindows`: engine windows of about 1 MiB, split
by key bytes using the engine's cheap size estimate) and prove it by
*measuring* what the engine returned (a counting `StorageEngine` wrapper), not
by asserting on the result.

**Make truncation self-describing and the new field optional, and the change
needs no cluster-version gate.** A capped reply cannot say "I stopped early"
without a response change (a gated shape). Instead the rule is "the reply's
key+value total exceeds the cap you sent": true for a replica that honoured the
cap, for an N-1 replica that ignored the unknown field and returned everything,
and for a fan-out that stopped at the first capped tablet; the false positive
costs one empty follow-up scan. The request field is `#[serde(default,
skip_serializing_if = "Option::is_none")]`, so an uncapped request is
byte-identical and every old fixture stays valid, with one new no-overwrite
fixture and a test that an older-shaped decoder ignores the field. The trap to
check before taking this route: an **old coordinator** must never be able to
reach a **new replica's** truncation without sending the field (it cannot, the
cap is opt-in per request).

**Justify a wire cap by what can reach it, not by the transport ceiling.** The
intra listener's 64 MiB frame cap was "big enough for anything"; the largest
legitimate frame is about 6 MiB (a 1 MiB HTTP body, times 4 for a JSON byte
array, because the leader, not the frame, carries the old images and index
rows). Write the derivation next to the constant and pin the ordering
(`largest legitimate < cap < ceiling`) in a test, so a later change that grows a
frame has to revisit the number.
