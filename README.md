# NeonOps

Kubernetes operator that runs self-hosted Neon Postgres on a small cluster. Commit a database declaration to Git, supply credentials, and let the operator provision storage, compute and a stable SQL endpoint.

**Early stage.** Create, restart, recovery after total loss, branches, point-in-time recovery and logical backup and restore are implemented in Go.

## Use

```sh
kubectl apply -k "github.com/sphr2k/neonops/config?ref=<version>"
```

Then apply a [NeonCluster and a NeonDatabase](docs/spec.md#user-outcome). NeonOps creates the [PostgreSQL instances](docs/spec.md#instances). Applications read host and credentials from the Secret `<name>-connection`. To go back in time or to copy a database, see [branches and point-in-time recovery](docs/spec.md#branches-point-in-time-recovery-and-dumps). After losing the cluster, follow [bootstrap intent](docs/spec.md#bootstrap-intent).

The operator image is `ghcr.io/sphr2k/neonops`, for amd64 and arm64. Set its version and digest in both `image` and `OPERATOR_IMAGE` of the Deployment; the operator uses its own image to upload backups.

## Develop

`mise run check` runs unit tests and lint, `mise run generate` updates CRDs and RBAC, `mise run e2e` runs the release gate on kind. CI and tasks come from the operator scaffold in [sphr2k/ci](https://github.com/sphr2k/ci) and are updated with `copier update`. A merge to `main` that changes the product releases a version.

## Why Neon?

Bottomless PostgreSQL: object storage is the primary store, local disks are a cache. A database can outgrow the pageserver volume. PostgreSQL with S3 backups, such as CloudNativePG, still needs the full data directory on local disk.

NeonOps serves one administrator on one cluster with one S3 provider and PostgreSQL 18 or 19. It runs the images of [Peat](https://github.com/Zabaca/peat), a maintained fork of Neon. An installation from before the instances [moves through a dump](docs/recovery.md#moving-from-an-older-registry).

## What survives a cluster rebuild?

Local persistent volumes serve normal restarts. Object storage holds Neon data and a separate operator registry. After loss of all local volumes, an administrator fences the old installation and authorizes recovery against the same registry. The operator rebuilds the database up to a verified remote recovery point. Recent acknowledged transactions can be lost.

NeonOps runs one pageserver, one safekeeper and one PostgreSQL Pod per instance. Small databases share an instance. It accepts downtime. A separate PostgreSQL database for control metadata is unnecessary in this design.

## Design documents

- [Product and API specification](docs/spec.md) — manifests, behavior and scope
- [Architecture](docs/architecture.md) — components, ownership and reconciliation
- [Recovery protocol](docs/recovery.md) — crash boundaries, fencing and cold attachment
- [Acceptance tests](docs/acceptance.md) — evidence required before release

## Decisions

1. [Use a single storage pair and a remote registry](docs/adr/0001-storage.md)
2. [Manage singleton Pods and PVCs directly](docs/adr/0002-workloads.md)
3. [Journal operations and require explicit takeover](docs/adr/0003-recovery.md)
4. [One phase for people, one condition per question](docs/adr/0004-status.md)
5. [Create users through SQL as members of two groups](docs/adr/0005-users.md)
6. [Declare databases and derive instances](docs/adr/0006-instances.md)

## License

NeonOps is licensed under the [Apache License, Version 2.0](LICENSE) (SPDX: Apache-2.0). See [ADR 0002](docs/adr/0002-workloads.md#source-reuse) for third-party code reuse.
