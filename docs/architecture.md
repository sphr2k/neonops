# Architecture

The [API proposal](spec.md) targets a single trusted administrative domain. Use Go and controller-runtime for the initial implementation. Keep the Neon HTTP client, storage adapter, operation planner and Kubernetes executor independently testable.

## Runtime boundaries

```mermaid
flowchart TD
  Git[GitOps] --> CR[Cluster, instance and database CRs]
  CR --> Op[NeonOps reconciler]
  Op --> Registry[(S3 registry and journal)]
  Op -->|management API| PS[Pageserver]
  PS -->|re-attach, validate| Op
  Op -->|manage| K[Pods, PVCs, Services and Jobs]
  App[Application] --> Svc[SQL Service per database]
  Svc --> C[Compute per instance]
  C -->|page reads| PS
  C -->|WAL| SK[Safekeeper]
  SK -->|WAL stream| PS
  PS --- B[Storage broker]
  SK --- B
  PS -->|layers and indexes| Data[(S3 runtime prefixes)]
  SK -->|WAL archive| Data
```

The operator owns lifecycle decisions. SQL traffic flows directly to compute. The broker supports discovery. It does not own placement. Use one stable internal Service per storage component. Management and data endpoints of the storage components require [tokens signed by the operator](spec.md#access-to-storage), and NetworkPolicies close what Neon cannot authenticate. Traffic inside the cluster is not encrypted.

| Component | Kubernetes representation | Replacement rule |
| --- | --- | --- |
| Broker | Deployment and Service | Stateless restart |
| Pageserver | Singleton Pod, Service, dedicated PVC | Reuse the known claim. Replace a lost one and attach every tenant at a higher generation. |
| Safekeeper | Singleton Pod, Service, dedicated PVC | Preserve local WAL, block unexplained volume replacement |
| Compute | One Pod per NeonInstance | Regenerate configuration and prove previous writer stopped |
| Database | Service and Secret per NeonDatabase | Created, closed and removed through SQL, without a restart |
| Finite operation | Job with bounded lifetime and scoped identity | Resume from durable evidence |
| Operator | Deployment with leader election | Read authoritative state before acting |

Use owner references on disposable children and explicit retention for claims. Label retained resources with their logical IDs. Record PVC and installation identities separately from stable database IDs. Never infer ownership from a name alone. Support delayed volume binding by creating the intended consumer before waiting for Bound. A local PV can pin a workload to an unavailable node. Surface that condition instead of substituting blank storage.

## Control loops

**Cluster reconciliation** validates storage capabilities, binds the installation, creates or verifies claims, starts the broker and storage Pods, checks management endpoints and coordinates storage-wide operations. Maintain a Kubernetes installation Secret with a randomly generated identity bound to the remote record. Loss of that identity requires explicit recovery. A copied Secret cannot prove exclusive ownership.

**Database reconciliation** waits for cluster readiness. It places a new database and records the instance, with its name, tenant and timeline IDs, in the registry before anything exists. Then it creates the NeonInstance if it is missing and belongs to NeonOps, waits until the instance serves, and creates or opens the database, its owner and its users through SQL. The Service opens last. After that a missing database is never created again. If the spec asks for another instance, it [moves the database](spec.md#moving-a-database), one step per reconcile, with every step in the registry first.

**Instance reconciliation** configures the tenant, waits for the exact generation to become Active, creates or inspects the recorded timeline and runs the Pod. Before a new Pod serves, it verifies tenant and timeline, closes the databases that are only retained and, in a branch, drops those that the registry does not place there. It stops an `Auto` instance without databases, and deletes the data of an instance that nobody needs. A timeout after creation requires inspection of the same ID. Never allocate a replacement ID on retry.

**Shared mutation coordinator** serializes changes to a cluster registry with conditional writes. Cluster recovery excludes all database mutations. Only the current owner and active operation may advance the journal. Reconcile from watches on CRs and children, plus bounded requeues for remote transitions. Return after each asynchronous step. Treat status as a projection that can be discarded.

## Source of truth

| Location | Owns |
| --- | --- |
| Git | Desired topology, stable IDs, recovery requests and secret references |
| Secret provider | Credentials needed to rebuild the installation |
| Kubernetes | Current objects, scheduling, observed status and local identity |
| S3 operator prefix | Ownership epoch, mappings, generations and operation history |
| S3 runtime prefixes | Neon indexes, layers and archived WAL |
| Local PVCs | Working data and potentially the only copy of recent acknowledged WAL |

Separate operator and runtime credentials where supported. Runtime Pods must have no access to the registry. Limit controller RBAC to managed namespaces and required resource types. Disable API token mounts for data-plane Pods and ordinary Jobs. Keep sensitive input out of Job arguments and logs.

## Pageserver upcalls

The pageserver calls its control plane. NeonOps serves this API over a stable internal Service, backed by the S3 registry.

| Call | When | Behavior |
| --- | --- | --- |
| `POST /re-attach` | Every pageserver start | Durably reserve a higher generation for each attached tenant, then return the tenants with their generations. Return only tenants the registry marks as attached to this owner. |
| `POST /validate` | Before remote deletions take effect | Confirm a tenant only if the supplied generation equals the latest reservation. |

The pageserver retries both calls until they succeed and serves no tenants before `re-attach` answers. A pageserver restart therefore needs a running operator and a reachable registry. Running databases continue while the operator is down, but remote deletions wait. Never use `control_plane_emergency_mode`: it attaches tenants with their last known generation and bypasses this protocol.

After loss of the pageserver volume, `re-attach` alone does not restore tenants. The operator checks their remote data and attaches them through the management API. This needs no recovery request: the safekeeper keeps WAL until it is archived and the pageserver has persisted it to object storage, so the new pageserver reads the rest from there.

## Neon adapter

Pin and contract-test the management API against each supported build. Use the pageserver tenant location configuration API in AttachedSingle mode, tenant status and timeline endpoints directly. The adapter owns version-specific request bodies, remote index layout, safekeeper bootstrap and compute configuration. Callers work in stable IDs and typed outcomes such as absent, activating, active, inconsistent and unavailable.

A single storage pair avoids distributed placement. Adding a second active pageserver requires revisiting [ADR 1](adr/0001-storage.md). See the [upstream storage controller design](https://github.com/neondatabase/neon/blob/main/docs/storage_controller.md) for the responsibilities this topology excludes.
