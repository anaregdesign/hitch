# Graceful handoff of a Group assignment

[Issue #195](https://github.com/anaregdesign/hitch/issues/195) extends the
[Subscribe contract](messaging.md) for one Keyspace, Topic partition and
Group. The wire changes are additive. Both peers need to implement the
extension for graceful handoff. An older peer can return UNIMPLEMENTED or
reject a competing Consumer immediately.

## HA-01. Authenticate the current owner

An assignment is the live delivery lease. It is distinct from an operator's
[assignment restriction](subscriptions.md). A Consumer identifies one
logical reader under an authenticated principal. Give competing processes
distinct Consumer names. Every successful readiness, heartbeat or delivery
frame carries its positive `assignment_epoch`. An offset-expired frame
confers no ownership. `Inspect` exposes the recorded Consumer as `owner`,
the epoch, deadline, generation and cluster incarnation. The recorded
owner alone cannot establish liveness.

Stop opening streams, cancel and join receives, then finish or abandon
outstanding processing. Call `Keyspace.ReleaseAssignment(ctx, sub, epoch)`
with the observed epoch and the Subscription pinned to the observed
incarnation. For successive short streams, set
`Subscription.ExpectedAssignmentEpoch` to a copy of the epoch from Inspect
or the last successful frame, including zero for a never-assigned Group.
A delayed, unpinned Subscribe is a fresh acquisition and could otherwise
reacquire after release. Use `AssignmentService.ReleaseAssignment`
through either the Gateway or Direct path. The Gateway uses the existing
messaging authorization and forwards through the SDK. No operator grant
is needed.

The Store checks the route, current incarnation, consume permission,
operator restriction, Group generation (zero for bootstrap), exact
authenticated principal, Consumer and epoch, and a lease deadline strictly
later than the authoritative partition time. Require a nonempty Consumer
and incarnation, and a positive epoch. Reject malformed requests,
unauthorized principals and stale evidence. A permitted but different
owner, generation, expired lease or epoch is fenced with ABORTED. Route and
incarnation errors retain their existing classification. A rejected
release changes no Group state.

## HA-02. Release without acknowledging

On success, commit one replicated Group update. Advance the epoch, clear
owner, principal, incarnation, deadline, all ranges including completed
gaps, and the last ACK receipt. Preserve the durable next offset, policy,
operator restriction, generation, negative ACK evidence, dead letter and
protected history. Reserve room for the next acquisition and reject
release with RESOURCE_EXHAUSTED if the current epoch exceeds 2^64 − 3.
The next acquisition advances the epoch again. A delayed release for the
same Consumer at an earlier epoch cannot disturb its replacement.

An ACK racing with release takes effect only if it commits first. If
offset 5 is still outstanding and 6 completed, release leaves the durable
next offset at 5. Both offsets can be redelivered with fresh tokens.
An ACK that drained through 6 before release leaves the next offset at 7.
After an uncertain reply, Inspect before deciding whether to retry the
exact request. Never substitute a newer epoch into that retry.

## HA-03. Wait on a competing owner

Set `Subscription.WaitForAssignment` to opt into waiting during the
opening Subscribe. The default remains immediate ABORTED. Only a live,
different owner can cause a wait. Validate permission, generation, start
offset and replay floor first. A parked or excluded Consumer cannot wait.
With an expected epoch, compare it on the first serialized read before
acquiring or waiting. A stale pin returns ABORTED even when the Group has
no owner. Inspect again after a mismatch. An exact pin on an expired lease
allows normal reacquisition. Once a competing lease has been observed and
the waiter admitted, subsequent checks may follow the lease through release
or expiry. The SDK updates a supplied pin on successful delivery, including
an empty frame, for automatic reconnects. An established Store stream whose
epoch was revoked cannot become a waiter.

Use the existing bounded stream admission. Register before the authoritative
read. Coalesce applied changes in a latched wake signal and retain it across
arming. Wait outside the writer gate without holding a snapshot. On an
applied release, relevant assignment change or the observed deadline, read
again under the normal quorum and serialization rules. An event grants no
ownership. If multiple waiters race, the first eligible acquisition commits,
and competitors recheck the new lease. No FIFO guarantee is provided.
Cancellation or leadership loss ends the Store wait and frees the slot.
SDK transport retries remain subject to the caller's context.

## HA-04. Recover from disconnect

A disconnect alone leaves durable state unchanged. Same-owner reconnects
can replay an active window. Without a successful release or renewal the
existing 30-second lease bounds crash recovery from the last grant or
renewal, subject to clock and quorum progress. At equality with the
deadline the old lease is invalid. A new assignment starts from the
durable next offset subject to normal filtering and retention. No implicit
ACK or seek occurs.

## HA-05. Evidence boundary

The model abstracts one routed Group, an already evaluated access check,
serialized transitions, distinct credentials, monotone time and an applied
notification. It does not prove authentication, Raft, clock progress,
transport scheduling, fairness, successful wake delivery or Go execution.
The implementation must compare transitions with executable Lean cases
and exercise Direct and Gateway handoff, denial, stale tokens, cancellation
and expiry against Stores.

## Verification

- `Hitch.Handoff.release_requires_owner` binds accepted releases to the live credentials and scope.
- `Hitch.Handoff.release_preserves_progress` keeps the durable prefix and clears outstanding authority.
- `Hitch.Handoff.retry_fenced` prevents a delayed release from revoking a later epoch.
- `Hitch.Handoff.old_open_fenced` rejects a delayed pinned open after release, even before takeover.
- `Hitch.Handoff.release_wakes` establishes a reason to recheck after application.
- `Hitch.Handoff.expired_available` covers expiry with no release event.
- `Hitch.Handoff.signal_latched` covers a signal arriving before the waiter arms.
