# NeonOps v1alpha1 specification

Status: proposed. The examples describe the intended API. The API group is provisional.

## Goal and scope

Provide bottomless PostgreSQL. S3 is the primary store. The pageserver volume is a cache and may be smaller than the database; the pageserver evicts layers and fetches them again on demand. Local volumes hold the only copy of WAL that has not reached S3 yet.

Support one administrator, one Kubernetes cluster, one S3 provider and PostgreSQL 16. Pin one tested set of image digests.

### Durability profiles

| | Homelab, implemented | Production, later |
| --- | --- | --- |
| Safekeepers | 1 | 3 on separate nodes, a commit needs 2 |
| Pageserver volume lost | Replaced automatically, no commit lost | Same |
| Safekeeper volume lost | Commits not yet in S3 are lost, usually about a minute, more under load. Requires a recovery request. | No commit lost, the member is refilled from its peers |
| Everything local lost | Same loss, recovery from S3 | Same loss, recovery from S3 |

Three safekeepers are how Neon is meant to run. One is a deliberate good-enough choice for a small cluster.

## User outcome

A GitOps user supplies an installed operator, a working default StorageClass, an S3-compatible bucket with an exclusive prefix and two Secrets in the workload namespace. Applying the following resources in either order must eventually produce a usable PostgreSQL endpoint. The user writes no PVCs, Pod manifests or initialization scripts.

```yaml
apiVersion: neonops.sphr2k.io/v1alpha1
kind: NeonCluster
metadata:
  name: home
  namespace: apps
spec:
  clusterID: home-eu-01
  storage:
    endpoint: https://s3.example.org
    region: auto
    bucket: databases
    prefix: home-eu-01/
    credentialsSecretRef: home-storage
  volumes:
    pageserver: { size: 10Gi }
    safekeeper: { size: 5Gi }
  bootstrap:
    mode: Create
    requestID: initial-01
---
apiVersion: neonops.sphr2k.io/v1alpha1
kind: NeonDatabase
metadata:
  name: inventory
  namespace: apps
spec:
  clusterRef: home
  databaseID: inventory
  postgresVersion: 16
  authSecretRef: inventory-auth
```

Sizes illustrate the interface. The pageserver size sets the cache, not the database limit. It must hold uncompacted layers and compaction output at the same time, otherwise the pageserver fills its disk and hangs. The operator therefore derives the layer size from the volume and makes Neon stall writes before the stack of uncompacted layers outgrows it. The minimum is 1Gi. Plan more for several databases with heavy writes. Reject any PostgreSQL major other than 16 before allocating remote resources.

## API contract

All references are namespaced. Resolve each Secret by name in the same namespace. The storage Secret supplies `accessKeyID` and `secretAccessKey`. The user-managed auth Secret supplies `username` and `password` and must be recoverable independently of Kubernetes. Never store their values in Git, status, events or the operator registry.

### Short-lived storage credentials

Replace `credentialsSecretRef` with `credentialsEndpoint` to run without a stored S3 key:

```yaml
  storage:
    endpoint: https://ACCOUNT.r2.cloudflarestorage.com
    bucket: databases
    prefix: neon/home-01/
    credentialsEndpoint:
      url: https://FORGE/v1/sts/cloudflare/r2/databases/neon/home-01/
      audience: forge
```

The endpoint speaks [AWS container credentials](https://docs.aws.amazon.com/sdkref/latest/guide/feature-container-credentials.html): a GET with the Kubernetes token as `Authorization` returns credentials with an expiry. NeonOps loads the URL as it is. The pageserver, the safekeeper, the backup Job and the operator load and renew credentials themselves, without restarts.

NeonOps creates the ServiceAccount `<cluster>-storage`. Grant `system:serviceaccount:NAMESPACE:CLUSTER-storage` read, write, delete, list and multipart access to the prefix. Backups use the same identity. When the endpoint is down while credentials expire, storage access fails until it is back. Acknowledged commits stay on the safekeeper.

Both fields can be exchanged on a running cluster. That restarts the storage Pods once.

| Resource | Contract |
| --- | --- |
| NeonCluster | One storage pair shared by its databases. Immutable clusterID, endpoint, bucket, region and normalized prefix. Each volume supports an optional storageClassName. Retain PVCs by default. A lost pageserver volume is replaced automatically. |
| NeonDatabase | One unsharded tenant, one current timeline, one writable compute and one application database named after databaseID. Immutable clusterRef, databaseID and major version. Reusing the data of a deleted resource requires `adoptExisting: true`. An optional `backup` block schedules logical dumps. |
| NeonBranch (later) | Separate writable child timeline with an explicit parent and optional historical LSN. Defer PITR and branch lifecycle until primary recovery passes. |

Require DNS label IDs and names. Validate derived resource names before mutation. Reject ambiguous prefix components, conflicting resource ownership and duplicate IDs. Bind stable logical names to the registry independently of Kubernetes UIDs. Never silently adopt a different database on rename.

Publish a ClusterIP Service named `inventory` on port 5432 and a Secret named `inventory-connection` with host, port, dbname, username and password. Use the same naming rule for other databases. Publish ready endpoints only after verifying the expected tenant and timeline via compute configuration and checking application login, database identity and a SQL probe. Block on a conflicting Service or Secret. Credential rotation needs a separate protocol and is outside this version.

## Bootstrap intent

- **Create** permits initial creation only with a verified empty prefix and exclusive ownership. A running installation resumes its own journal on reconcile. Applying the same Git commit to a new Kubernetes installation must never imply permission to take over.
- **Recover** consumes a unique requestID and the expected prior ownership epoch. After independently fencing the old installation, replace the bootstrap block in Git with the example below. Reapplying a completed request is a no-op on its bound installation. Another replacement requires a fresh request.
- **Missing or conflicting evidence** blocks mutation. A missing registry next to existing data, denied access, timeouts and an empty bucket in Recover mode must never trigger initialization.

```yaml
bootstrap:
  mode: Recover
  requestID: rebuild-02
  expectedEpoch: 1
  previousOwnerFenced: true
```

The flag records an administrator's assertion. It cannot stop an old process. Restrict changes to trusted infrastructure administrators. See the [recovery protocol](recovery.md).

## Lifecycle and status

- A missing cluster, Secret or pending claim yields a specific waiting condition and requeue. A fresh database on an existing cluster may proceed only after cluster ownership is established.
- Report observedGeneration, Ready, Progressing, RecoveryRequired and Degraded conditions with reason, transition time and actionable messages. Expose active request ID, epoch, logical mappings and last verified remote LSN per timeline when known. Distinguish stale evidence from a current measurement.
- Deletion withdraws endpoints and stops owned compute before cleanup. Block cluster deletion while dependent databases are active. Retain remote data, registry entries and claims. Reuse requires explicit recovery or adoption. No implicit purge, including on GitOps prune. Namespace deletion can still destroy PVCs.
- On compatible image updates pin a tested component set, serialize changes and check readiness before routing traffic. Block unknown on-disk compatibility and major upgrades. No automatic downgrade.

## Workload lifecycle

Keep the Kubernetes mechanics in a small Go package such as `internal/workload`. The cluster and database reconcilers decide which process may run, when replacement is safe and which recovery step is authorized. The package takes Kubernetes types and explicit identities. It must work without Neon API calls or CloudNativePG CRDs.

| Operation | Required behavior |
| --- | --- |
| `Inspect` | Read the Pod, expected claim UIDs, current consumers and related Jobs. Report readiness, termination, missing or conflicting claims, and pending operations separately. Never mutate. |
| `EnsureStopped` | Stop only the expected Pod UID. Wait for termination and any required volume release. Report uncertainty to the reconciler for fencing. |
| `EnsureRunning` | Converge a permitted singleton on its recorded claims. Return a replacement request for immutable drift. Never recreate a missing claim with existing data history. |
| `EnsureJob` | Bind the Job to a durable operation and step ID. Inspect existing work and verify the input digest. Require a confirmed receipt before advancing. |

Each call must tolerate replay and expose pending, blocked or complete outcomes. A PVC without a Pod may belong to a pending Job. Reattach only after checking operation ownership, claim identity and permission to start. Treat Pod readiness as an availability signal. It cannot establish writer exclusion.

Use CloudNativePG's [PVC classifier](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/reconciler/persistentvolumeclaim/status.go#L245) and [instance reattachment loop](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/internal/controller/cluster_create.go#L1593) as implementation references. [ADR 0002](adr/0002-workloads.md#source-reuse) covers copying, adaptation and optional Go module reuse.

Verify that a controller restart during an offline Job cannot start a second volume consumer, a recreated same-name PVC with a different UID blocks startup, and a harmless API default does not trigger a replacement loop.

## Delivery order

1. Prove create, connection and ordinary Pod replacement with real Neon binaries.
2. Prove recovery after total local loss. Steps 1 and 2 are the release gates in [acceptance](acceptance.md).
3. Ship scheduled logical backups to a location outside the cluster prefix. They are the only way back after losing the registry. Part of the first release.
4. Add branch creation, isolated logical restore and optional preparation Jobs. Exclude HA, sharding, automatic failover, arbitrary hooks and scale-to-zero from the first release.
