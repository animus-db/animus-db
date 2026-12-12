# Bind-and-hold needs a `run_bound_*` start entry point for every node shape

Found while doing #1433 (control-only, split, per-process and lone-voter
bring-ups still on the `free_addrs` + retry loop after #1421).

`support::bring_up_deadline` could only replace the old retry loop for
combined nodes because `run_bound_node` exists: it takes an already-bound
`BoundNode`, so a test binds every node (holding its listeners), builds the
config from the *bound* addresses, then starts. The control-only and
data-only shapes had only `run_node_control`/`run_node_data`, which bind
inside, so their tests were stuck with allocate-then-rebind (and a retry).

What to do for a new node shape: split the production `run_node_*` into
"validate + bind" and `run_bound_node_*` (apply config + start), and have the
former call the latter, so the test path and the binary path share one body.
Add a getter for any bound address the config needs (`BoundDataNode` had no
`internal_addr`). Then a `support` helper binds all, assembles the config,
starts.

Smaller points:

- A test that deliberately goes through `run_node` (`per_process`: it models
  `--config --node I` after a JSON round trip) does not need `Node::bind`: ports
  from `support::reserve_addrs` are already held for the process, so a
  no-retry `run_node` on them cannot be stolen. Say so in a comment.
- A "bind n, start 1" lone-voter node can drop the unstarted `BoundNode`s: the
  `reserve_addrs` reservations keep the ports claimed and still refuse
  connections, as an absent peer's would; holding live listeners would change
  the test (connects would hang instead of being refused).
- Check no test asserts on the old `node-{attempt}-{i}` / `a{attempt}-c{i}` dir
  names before renaming (`rg 'node-0-|a0-'`).
- Deadline-based `loop { ... attempt += 1 }` bring-ups (`advertise_host`,
  `config_node_identity`, `shared_wal_e2e`, `encryption_at_rest*`, the
  `join_extra` copies) are the same race in a different shape; they need
  per-node config (advertise host, ids, key paths) set at bind time and were
  not covered by #1421/#1433.
