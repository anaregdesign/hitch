# Hitch

Hitch is a Go distributed key-value store designed around Tarp, Raft-backed key-range shards, a direct Go SDK, and an optional stateless Gateway. Flashlight is the first planned integration.

Start with the [adopter contract](docs/adopting.md) for the consistency, retry and deployment guarantees. Read the [Hitch specification](docs/specification.md) for the architecture, API design process, and release policy. Use the [Go SDK](sdk/README.md), [Kubernetes reference](deploy/kubernetes/README.md), or [Docker Compose fixture](deploy/compose/README.md) to run Hitch. The [operations guide](docs/operations.md) covers monitoring, credential rotation, and recovery.

Use the [Hitch glossary](docs/glossary.md) for names in implementation identifiers, comments, and documentation.
