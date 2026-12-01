# Hitch operations

## Online shard placement

Connect with an operator certificate to any of the three catalog Store endpoints.
Try another configured endpoint on `Unavailable`. Discover a current route with
`PlacementService.LookupShard`. Pass a physical position consisting of the
four-byte big-endian Keyspace ID and the logical key bytes.

Use `TopologyAdminService.SubmitTopologyChange` with a 16-byte random request ID
and the current cluster incarnation. Save both fields before submission. Use
`GetTopologyChange` with that ID until it reaches a terminal state. A retry
resubmits the same request and ID. The catalog rejects attempts to reuse an ID for
a different operation.

### Split a shard

Look up the route at the desired split position. Submit `split_shard` with the
full current `ShardTarget` and the physical split key strictly inside that range.
After success, look up both sides again. The exact boundary belongs to the
upper child. The transferred range can return a retryable rejection during
cutover. A Store that missed the split can bootstrap from the retained parent
state after the child has started serving.

### Add a Store and relocate a voter

1. Provision a fresh data directory, unique Store ID and mTLS materials. Configure
   the existing catalog seed origins and start the Store with
   `HITCH_STORE_BOOTSTRAP=false`.
2. Submit `register_store` with its Store ID and advertised HTTPS origin. Wait for
   success before requesting a move.
3. Submit `move_replica` with the current target, the outgoing replica ID from
   the route and the new Store ID. Wait for success, then confirm the new
   membership with a fresh lookup.

The catalog resumes interrupted work with the same request ID. Preserve the
data directories while restarting members during a change. The Store binds
each data directory to its original incarnation and refuses mismatched data.

[RPC topology contract](rpc-contract.md#placement-and-topology) · [Startup settings](configuration.md)

## Transaction recovery

The primary Store leader waits five seconds from its first observation of a
pending primary before proposing expiry. Election or ownership change starts a
new wait for that leader. Once the primary reaches a terminal state, the Store
worker resolves the manifest through the current shard map. Use an
absence-guarded receipt in a public Apply when the caller needs to reconcile a
lost response. [Receipt example](../sdk/README.md)
