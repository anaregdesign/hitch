# Hitch Documentation (`docs`)

Choose a guide by the work you are doing. The specification and RPC contract
define the behavior shared by the SDK, Gateway, and Store.

## Core guides & specifications

| Task | Start with | Contents |
| --- | --- | --- |
| Use Hitch in an application | [Adopting Hitch](adopting.md) | Choose the Direct Go SDK or Gateway. Read the Keyspace, consistency, receipt reconciliation, `RetryCAS`, and queue contracts. |
| Deploy Hitch | [Deployment profiles](../deploy/README.md) and [configuration](configuration.md) | Select Compose or Kubernetes, set identities and endpoints, and choose configuration for the Store and Gateway. |
| Operate a cluster | [Operations](operations.md) | Change placement, balance leaders, interpret metrics, rotate credentials, back up, restore, and migrate. |
| Implement or change behavior | [Specification](specification.md) and [RPC contract](rpc-contract.md) | Find architecture and invariants, then look up wire behavior, limits, scopes, and retries. |
| Qualify a release | [Release qualification](release-qualification.md) | Follow the source, safety, independent-host, and published-artifact gates. |
| Look up a term | [Glossary](glossary.md) | Find the exact names used for placement, transactions, reads, and storage. |

## Benchmarks

See the [benchmark harness and reporting workflow](../benchmarks/README.md)
and the [historical results index](https://github.com/anaregdesign/hitch/issues/95).

## Verification

The [Lean guide](../formal/README.md) explains how to change a contract,
review its proof references, and run both checks. Each guide points to the
theorems and runtime checks relevant to that page.

- `Hitch.KV.namespace_isolation` covers the Keyspace contract shared by the adopter guide and RPC reference.
- `Hitch.Qualification.qualificationRequiresMatchedEvidence` covers the relationship between qualification criteria and recorded evidence.

Use the runtime instructions in each guide to verify the implementation,
deployment configuration, and measured outcomes.
