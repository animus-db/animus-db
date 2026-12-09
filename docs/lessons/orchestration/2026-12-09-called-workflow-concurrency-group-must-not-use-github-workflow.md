# A reusable workflow's concurrency group must not use `github.workflow`

Date: 2026-12-09

Making `e2e-kind.yml` callable from `release.yml` (`workflow_call`) would have
put the called run in the caller's concurrency group: inside a called workflow
`github.workflow` is the CALLER's name, so `${{ github.workflow }}-${{ github.ref }}`
equals release.yml's own group. With the caller's `cancel-in-progress: false`
the called run queues behind its own caller and the release deadlocks (or the
call is cancelled). Use a fixed prefix (as `chaos.yml` already does).

Also: `github.event_name` inside a called workflow is the caller's event, so a
job guarded by `!= 'pull_request'` runs when called from a tag push. That is
what makes the k8s-compat legs usable as a release gate without edits.
