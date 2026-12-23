# NeonOps

Design proposal for a Kubernetes operator that runs self-hosted Neon Postgres on a small cluster. Commit a database declaration to Git, supply credentials, and let the operator provision storage, compute and a stable SQL endpoint.

**Design stage.** This repository contains a specification and architecture decisions. There is no installable operator or CRD yet.

## Why Neon?

Bottomless PostgreSQL: object storage is the primary store, local disks are a cache. A database can outgrow the pageserver volume. PostgreSQL with S3 backups, such as CloudNativePG, still needs the full data directory on local disk.

NeonOps serves one administrator on one cluster with one S3 provider and one PostgreSQL major version.

## What survives a cluster rebuild?

Local persistent volumes serve normal restarts. Object storage holds Neon data and a separate operator registry. After loss of all local volumes, an administrator fences the old installation and authorizes recovery against the same registry. The operator rebuilds the database up to a verified remote recovery point. Recent acknowledged transactions can be lost.

The first release targets one pageserver, one safekeeper and one writable compute per active timeline. It accepts downtime. A separate PostgreSQL database for control metadata is unnecessary in this design.

## Design documents

- [Product and API specification](docs/spec.md) — proposed manifests, behavior and scope
- [Architecture](docs/architecture.md) — components, ownership and reconciliation
- [Recovery protocol](docs/recovery.md) — crash boundaries, fencing and cold attachment
- [Acceptance tests](docs/acceptance.md) — evidence required before release

## Proposed decisions

1. [Use a single storage pair and a remote registry](docs/adr/0001-storage.md)
2. [Manage singleton Pods and PVCs directly](docs/adr/0002-workloads.md)
3. [Journal operations and require explicit takeover](docs/adr/0003-recovery.md)

## License

NeonOps is licensed under the [Apache License, Version 2.0](LICENSE) (SPDX: Apache-2.0). See [ADR 0002](docs/adr/0002-workloads.md#source-reuse) for third-party code reuse.
