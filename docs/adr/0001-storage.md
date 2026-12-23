# ADR 0001 — Single storage pair with a remote registry

Status: proposed

## Context

Small installations need to rebuild from Git, external credentials and object storage after losing every node. The [Lovable operator](https://github.com/lovablelabs/neon-operator) uses the upstream storage controller for cluster, project and branch management. That controller requires durable PostgreSQL metadata, including generations. Removing its Deployment alone would leave those callers without an implementation.

## Decision

Implement a dedicated reconciler for one pageserver, one safekeeper and one broker per cluster. Address the pageserver management API directly and serve the pageserver's `re-attach` and `validate` [upcalls](../architecture.md#pageserver-upcalls) from the registry. Persist tenant identities, generation reservations and operation receipts in a conditional-write S3 registry. Keep PVCs for ordinary restarts. Require a dedicated prefix and one administrative owner.

## Alternatives and consequences

A full storage controller provides distributed placement and migration at the cost of a separate recovery dependency. Kubernetes status alone disappears with etcd. Inferring ownership from bucket listings cannot recover application mappings or ambiguous operations.

Serving the upcalls makes the operator a dependency of every pageserver start. The pageserver's emergency mode avoids that dependency but skips generation safety, so it is rejected.

One safekeeper serves the homelab profile and is the only reason a lost local volume can cost commits. A production profile with three safekeepers on separate nodes is planned. It needs peer refill of a replaced member before that member votes again. Rebuilding a safekeeper from the WAL archive in object storage was rejected: Neon has no ready procedure for it, and at low write rates the pageserver persists sooner than partial segments are archived.

The chosen topology accepts downtime and possible loss of recent WAL after local storage loss. It makes NeonOps responsible for fencing and version compatibility. Revisit before adding sharding, automatic failover or multiple pageservers. See [recovery](../recovery.md).
