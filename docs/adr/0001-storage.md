# ADR 0001 — Single storage pair with a remote registry

Status: accepted

## Context

Small installations need to rebuild from Git, external credentials and object storage after losing every node. The [Lovable operator](https://github.com/lovablelabs/neon-operator) uses the upstream storage controller for cluster, project and branch management. That controller requires durable PostgreSQL metadata, including generations. Removing its Deployment alone would leave those callers without an implementation.

## Decision

Implement a dedicated reconciler for one pageserver, one safekeeper and one broker per cluster. Address the pageserver management API directly and serve the pageserver's `re-attach` and `validate` [upcalls](../architecture.md#pageserver-upcalls) from the registry. Persist tenant identities, generation reservations and operation receipts in a conditional-write S3 registry. Keep PVCs for ordinary restarts. Require a dedicated prefix and one administrative owner.

## Alternatives and consequences

A full storage controller provides distributed placement and migration at the cost of a separate recovery dependency. Kubernetes status alone disappears with etcd. Inferring ownership from bucket listings cannot recover application mappings or ambiguous operations.

Serving the upcalls makes the operator a dependency of every pageserver start. The pageserver's emergency mode avoids that dependency but skips generation safety, so it is rejected.

One safekeeper is the only reason a lost local volume can cost commits. Three safekeepers on separate nodes would avoid that, but are not planned. Neither are multiple pageservers or automatic failover. NeonOps serves one user who accepts downtime and the loss of roughly the last minute of commits when the safekeeper volume is lost. Recovery from Git and S3 is enough. Rebuilding a safekeeper from the WAL archive in object storage was rejected: Neon has no ready procedure for it, and at low write rates the pageserver persists sooner than partial segments are archived.

The chosen topology makes NeonOps responsible for fencing and version compatibility. See [recovery](../recovery.md).
