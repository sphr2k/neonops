# NeonOps v1alpha1 specification

Status: proposed. The examples describe the intended API. The API group is provisional.

## Goal and scope

Provide bottomless PostgreSQL. S3 is the primary store. The pageserver volume is a cache and may be smaller than the database; the pageserver evicts layers and fetches them again on demand. Local volumes hold the only copy of WAL that has not reached S3 yet.

Support one administrator, one Kubernetes cluster, one S3 provider and the PostgreSQL majors 18 and 19. Use 19 for new databases. Pin one tested set of image digests: one storage image and a compute image per major, all from one release of [Peat](https://github.com/Zabaca/peat), the maintained fork of Neon.

### Durability

A cluster has one pageserver, one safekeeper and one broker.

| Lost | Effect |
| --- | --- |
| Pageserver volume | Replaced automatically, no commit lost |
| Safekeeper volume | Commits not yet in S3 are lost, usually about a minute, more under load. Requires a recovery request. |
| Everything local | Same loss, recovery from S3 |

Three safekeepers are how Neon is meant to run. One is a deliberate good-enough choice for a small cluster. More safekeepers, multiple pageservers and automatic failover are [not planned](adr/0001-storage.md#alternatives-and-consequences).

## User outcome

A GitOps user supplies an installed operator, a working default StorageClass, an S3-compatible bucket with an exclusive prefix and two Secrets in the workload namespace. Applying the following resources in either order must eventually produce a usable PostgreSQL endpoint. The user writes no PVCs, Pod manifests, initialization scripts or [instances](#instances).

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
  postgresVersion: 19
  authSecretRef: inventory-auth
```

Sizes illustrate the interface. The pageserver size sets the cache, not the database limit. It must hold uncompacted layers and compaction output at the same time, otherwise the pageserver fills its disk and hangs. The operator therefore derives the layer size from the volume and makes Neon stall writes before the stack of uncompacted layers outgrows it. The minimum is 1Gi. Plan more for several databases with heavy writes.

A database that is rewritten as a whole needs a pageserver volume about as large as itself. When writes have touched most of a database, the pageserver may create image layers for all of it in one pass, and none of them can be evicted before the pass ends. No Neon setting limits that pass. If its output does not fit, compaction fails with `No space left on device`. After five failures the pageserver stops compacting for 24 hours and then stops accepting WAL. Restarting the pageserver Pod starts compaction again.

Reject any other PostgreSQL major before allocating remote resources.

## API contract

All references are namespaced. Resolve each Secret by name in the same namespace. The storage Secret supplies `accessKeyID` and `secretAccessKey`. The user-managed auth Secret supplies `username` and `password` and must be recoverable independently of Kubernetes. Never store their values in Git, status, events or the operator registry. The registry records only the username of the owner.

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
| NeonInstance | One PostgreSQL Pod with one unsharded tenant and one current timeline. It holds one or more databases. NeonOps creates it, or the administrator does. Immutable clusterRef and major version. See [Instances](#instances). |
| NeonDatabase | One application database named after databaseID, with its owner, Service and connection Secret, in one instance. Immutable clusterRef and databaseID. Another major version or placement [moves it](#moving-a-database). Reusing the data of a deleted resource requires `adoptExisting: true`. An optional `backup` block schedules logical dumps. Optional `users` add [read-only and read-write logins](#users). An optional `source` starts it as a [branch, a past state or a restored dump](#branches-point-in-time-recovery-and-dumps). |

### Instances

A NeonDatabase says what it needs, and NeonOps finds the instance. The status of the database names it.

| In the NeonDatabase | Instance |
| --- | --- |
| Only `postgresVersion` | The shared one of this version in the cluster |
| `memory: 1Gi` | One of its own with 1 GiB as request and limit |
| `instanceRef: big` | The NeonInstance `big`. Another version or `memory` next to it is refused. |
| `source` without `dumps` | One of its own, because a branch contains the whole timeline |

The names are visible and end with random characters, such as `home-pg19-x7k2p` for the shared instance of the cluster `home` or `inventory-pg19-b3m9q`. A recovery uses the recorded names again.

```yaml
apiVersion: neonops.sphr2k.io/v1alpha1
kind: NeonInstance
metadata:
  name: home-pg19-x7k2p
  namespace: apps
spec:
  clusterRef: home
  postgresVersion: 19
  provisioning: Manual
  memory: { request: 256Mi, limit: 2Gi }
```

`provisioning` says who owns the object:

- `Auto`: NeonOps created it, sets its memory and removes it after its last database. Do not create such an object yourself, without a database it disappears again.
- `Manual`: The administrator owns it, which is the default for a new object. NeonOps never changes its spec or removes it. To take over an instance of NeonOps, put the object into Git with its name and `Manual`. No data moves. The databases in it stay as they are and need no `instanceRef`.

An instance with databases cannot be deleted. The deletion waits, and the instance keeps running until the last NeonDatabase is gone.

#### Memory

A shared instance requests 128Mi and is limited to 512Mi, and one database in it gets at most 20 connections. The cluster sets both for all its shared instances, and the memory also for branches without `memory`:

```yaml
spec:
  sharedInstances:
    memory: { request: 128Mi, limit: 512Mi }
    connectionLimit: 20
```

`shared_buffers` is a quarter of the limit and at least 128MB. The connection limit also applies in a `Manual` instance, but not to a database with an instance of its own. The memory can be changed at any time, which restarts the instance once and interrupts its databases for some seconds. NeonOps never raises it itself. If the instance was killed because it needed more, it and its databases report `MemorySufficient` False.

#### Isolation

- The names of databases, owners and users must be unique within an instance, because PostgreSQL shares roles between its databases. A second one reports `NameConflict` or `UserConflict` and changes nothing.
- Only the owner and the declared users can connect to a database. An owner cannot reach the neighbours, their roles or the WAL, and cannot create databases.
- An owner may create roles in its migrations. They belong to its database and disappear with it. Such a role needs `GRANT CONNECT ON DATABASE` to log in itself.
- An owner can create these extensions: `pg_prewarm`, `pg_trgm` and, only with 19, `vector`. The images of Peat contain no others that are trusted.
- Memory, CPU and connections are shared. A database that needs a guarantee gets `memory`.

### Moving a database

A database moves to another instance if its spec asks for one: after raising `postgresVersion`, which is the major upgrade, after changing `instanceRef`, and after adding or removing `memory`. Nothing else has to be done. The Service, the connection Secrets, the owner, the users and their passwords stay the same, and the neighbours in both instances keep running.

1. While the database serves, NeonOps places it, waits for the new instance and refuses what cannot work: a downgrade (`DowngradeUnsupported`), a role or database name that the new instance already has (`NameConflict`), an extension that an owner cannot create there (`ExtensionUnavailable`), a role with more than 58 characters (`NameTooLong`).
2. It closes the Service and the database to all logins and ends all sessions. No commit is acknowledged after that.
3. The Job `<name>-move` copies the database with `pg_dump` and `pg_restore` of the new version directly between the instances. It uses no backup location, but space on the node for the compressed dump.
4. When the copy has reached object storage, the registry switches and the database opens in the new instance.

Applications have to reconnect. The interruption is the time of the copy plus one to two minutes until it is in object storage.

**The copy contains** all objects with their owners and privileges, default privileges, row-level security, sequence positions, large objects and the statistics of the planner. It also contains all roles of the database, including those of migrations, with passwords, memberships and settings, and the settings of the database. It does not contain the locale of the database, because all databases use the one of their instance.

**If the copy fails,** the old database opens again and the condition `Ready` is False with the reason `MoveFailed`. `Available` stays True. NeonOps does not try again by itself. Read the logs of the Job, fix the cause and delete the Job to try again, or restore the spec to give up. Restoring the spec also cancels a move that is running.

**The old copy** stays in the old instance, closed to all logins. It is not in the way if the database moves back later. A [`time`](#branches-point-in-time-recovery-and-dumps) before the move is taken from it, with the `postgresVersion` it had then. An `Auto` instance that holds nothing but old copies stops and keeps its data.

`keepPreviousCopyFor` says how long it stays:

```yaml
spec:
  postgresVersion: 19
  keepPreviousCopyFor: 7d
```

- It takes whole days, counted from the moment the move closed the database. The default is `7d`, like the history. `0d` deletes the copy as soon as the database serves in its new instance.
- It can be changed at any time and also applies to copies that already exist. A deletion that has begun is not taken back.
- If nothing but such copies is left in an `Auto` instance, the whole instance goes away with everything in object storage. Otherwise only the copy and its roles are dropped, and the neighbours keep running. NeonOps starts a stopped instance for that and stops it again. A `Manual` instance is never removed.
- **Once the copy is gone, a point in time before the move is no longer available.** It is refused with `HistoryUnavailable`. This cannot be undone.
- The copy stays while the database is moving or not ready, while [`DataIntact`](#damaged-data) is not True, while a branch still has to start from its instance, and while a branch depends on an instance that would go away with it. The database stays ready.
- A failed deletion changes nothing in the status. The operator logs the reason and tries again.
- A database whose NeonDatabase was deleted with `Retain` keeps its old copies until it is adopted.

### Branches, point-in-time recovery and dumps

`source` says what a new database starts with. It takes effect once, when the databaseID is created, and is immutable. The original database is never changed. Check the new database, then point the application to it.

```yaml
apiVersion: neonops.sphr2k.io/v1alpha1
kind: NeonDatabase
metadata:
  name: inventory-restore
  namespace: apps
spec:
  clusterRef: home
  databaseID: inventory-restore
  postgresVersion: 19
  authSecretRef: inventory-auth
  deletionPolicy: Delete
  source:
    databaseID: inventory
    time: "2026-12-23T10:00:00Z"
```

| `source` | Result |
| --- | --- |
| `databaseID` | Branch with every commit acknowledged before its creation. Shares storage with the original, so it takes seconds and no extra space until data diverges. |
| `databaseID`, `time` | Point-in-time recovery: the same branch, but with the commits up to that moment. History reaches back 7 days, also across an earlier recovery or branch point, and across a move while the [old copy](#moving-a-database) exists. |
| `databaseID`, `dumps` | Import of the newest scheduled dump in the `dumps` location, or of the newest one uploaded up to `time`. Needs no Neon data and works in a new cluster. |

- A source may be a database whose NeonDatabase was deleted, because its data is retained.
- A branch contains only this database. NeonOps drops its neighbours and their roles from the branch before the Service opens.
- A `time` before the database was created is refused with `HistoryUnavailable`, and so is one before a move whose [old copy](#moving-a-database) was deleted. While a [move](#moving-a-database) had it closed, its last state before the move counts.
- A branch keeps the PostgreSQL database name of its source. Applications read `dbname` from the connection Secret.
- A branch needs the owner username of its source, because the tables belong to that role. The password may differ.
- A dump may come from an older PostgreSQL major. Every extension it uses must be one that [the owner can create](#isolation).
- A dump is imported in a single transaction, without owners and grants, as the application user. The Service stays closed until the import has succeeded. A failed import leaves an empty database and reports `ImportFailed`. Delete the Job `<name>-import` to try again.

### Users

The user in `authSecretRef` owns the database and runs the migrations. `users` adds logins that only work with data.

```yaml
spec:
  authSecretRef: inventory-auth
  users:
    - name: grafana
      access: ReadOnly
      passwordSecretRef: inventory-grafana
```

| | Owner | ReadWrite | ReadOnly |
| --- | --- | --- | --- |
| Read | yes | yes | yes |
| INSERT, UPDATE, DELETE, use sequences | yes | yes | no |
| Create or change tables, TRUNCATE | yes | no | no |
| Row-level security | bypassed | applies | applies |

- `name` is the PostgreSQL role and must be unique in the [instance](#isolation). The Secret supplies `password`. Each user gets a Secret `<database>-connection-<name>` with the same keys as the one of the owner.
- Access covers every schema of the owner, including tables the owner creates later. It does not cover objects of other roles. Anything finer belongs in the migrations of the application.
- Adding, changing and removing a user needs no restart. A new password applies within about a minute.
- Removing a user closes its sessions and drops the role. Objects it owns pass to the owner. No data is deleted.
- NeonOps manages the roles `neonops_readonly_<database>` and `neonops_readwrite_<database>` and their members, and no other role. Do not grant them to a role of a migration, it would be removed as an undeclared user. A user whose name belongs to another role reports `UserConflict`.
- A branch inherits the logins of its source, with their passwords. Before the Service opens, NeonOps removes every managed user that the new database does not declare or whose Secret is missing. Roles from migrations stay as they are.
- After the import of a dump the users are created again.

The status lists every user, and the condition `UsersReady` says whether all of them can log in. It does not change `Ready`. If one fails, the phase is `Degraded`.

The username of the owner cannot change, because the tables would stay with the old role and its login would keep working. It is recorded in the registry. Another username reports `OwnerMismatch`. It has at most 58 characters. A new password applies within about a minute and needs no restart.

### Deletion

`deletionPolicy: Retain` is the default. It closes the database to all logins and keeps its data. A new NeonDatabase with `adoptExisting: true` opens it again. Once it is closed, its names in the instance are free for others. If PostgreSQL cannot be reached, the NeonDatabase goes away anyway and the instance closes the database as soon as it runs. A database that never became ready has nothing to keep and is removed.

`Delete` drops the database, its roles and the closed copies that [moves](#moving-a-database) left behind, without waiting for `keepPreviousCopyFor`. This cannot be undone. The neighbours keep running. The last database of an `Auto` instance takes the instance along, which removes everything from the pageserver, the safekeeper and object storage. In an instance with other data, the history still contains the database for up to 7 days.

An `Auto` instance stops after its last NeonDatabase. If it still holds retained data, the data stays, and the instance comes back under its name when the data is adopted. The policy may be changed at any time before the deletion. Deletion waits while a branch still depends on the data. Dumps are never deleted by NeonOps. Expire them with a lifecycle rule of the bucket.

Require DNS label IDs and names. Validate derived resource names before mutation. Reject ambiguous prefix components, conflicting resource ownership and duplicate IDs. Bind stable logical names to the registry independently of Kubernetes UIDs. Never silently adopt a different database on rename.

Publish a ClusterIP Service named `inventory` on port 5432 and a Secret named `inventory-connection` with host, port, dbname, username and password. Use the same naming rule for other databases. Publish ready endpoints only after verifying the expected tenant and timeline via compute configuration and checking application login, database identity and a SQL probe. Block on a conflicting Service or Secret.

## Access to storage

Neon's own authentication protects the storage components. NeonOps creates one Ed25519 key pair per cluster in the Secret `<cluster>-storage-keys`. The pageserver and the safekeeper hold only the public key. Every other access needs a token that NeonOps signs.

| Holder | Token permits |
| --- | --- |
| Operator | Management of the pageserver and the safekeeper |
| Pageserver | Reading WAL from the safekeeper |
| Compute | Data of its own tenant. An instance and its branches share a tenant. |

Without a token both answer only `/v1/status`, `/metrics` and profiling, the pageserver also its API description. Neon tokens do not expire. To replace the keys, delete the Secret. All storage and compute Pods then restart once.

NetworkPolicies are the second layer, and the only one for two ports without authentication, the storage broker and the internal port 3081 of a compute:

| Component | Reachable from |
| --- | --- |
| Broker | Pageserver, safekeeper |
| Pageserver | Data port 6400 from computes. Management port 9898 from everywhere, protected by the token. |
| Safekeeper | Data port 5454 from computes and the pageserver. Management port 7676 from everywhere, protected by the token. |
| Compute | PostgreSQL and port 3080, which serves metrics and rejects everything else |

Prometheus can scrape `/metrics` on 9898, 7676 and 3080 without credentials.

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

## Lifecycle

- A missing cluster, Secret or pending claim yields a specific waiting condition and requeue. A fresh database on an existing cluster may proceed only after cluster ownership is established.
- Report progress and problems as described in [Status](#status).
- Deletion withdraws endpoints and stops owned compute before cleanup. Block cluster deletion while dependent databases are active. Retain remote data, registry entries and claims unless `deletionPolicy: Delete` was set. Reuse requires explicit recovery or adoption. No implicit purge, including on GitOps prune. Namespace deletion can still destroy PVCs.
- On compatible image updates pin a tested component set, serialize changes and check readiness before routing traffic. Block unknown on-disk compatibility. A major upgrade happens only through a [move](#moving-a-database). No downgrade.
- If a cluster holds data of a major that this version cannot run, the cluster and all its databases report `UnsupportedPostgresVersion`. Nothing running is replaced and scheduled dumps continue, but nothing is repaired either. The same holds for a registry that another version of NeonOps wrote, reported as `UnsupportedRegistry`. See [moving from an older registry](recovery.md#moving-from-an-older-registry).

## Status

The status answers three questions: can the application connect, is something wrong, and who has to act. [ADR 0004](adr/0004-status.md) explains the shape.

```yaml
status:
  phase: Degraded
  message: 'backup: Job orders-backup-2944 failed in container upload'
  observedGeneration: 4
  instance: home-pg19-x7k2p
  postgresVersion: 19
  tenantID: 1f0c…
  timelineID: 8ab2…
  connection:
    host: orders.apps.svc
    port: 5432
    database: orders
    secretName: orders-connection
  users:
    - {name: grafana, ready: true, secretName: orders-connection-grafana}
    - {name: worker, ready: false, message: 'waiting for Secret "orders-worker"'}
  recovery:
    recoverableTime: "2026-12-24T10:42:00Z"
    recoverableLSN: 0/14EE2C0
  backup:
    lastSuccessTime: "2026-12-21T03:00:41Z"
    lastAttemptTime: "2026-12-24T03:00:00Z"
  conditions: []
```

### Phase

`phase` and `message` are for people. Everything else reads conditions. If several phases apply, the first one in this table wins.

| Phase | Meaning | Who acts |
| --- | --- | --- |
| `Deleting` | Being deleted. The message names what it waits for. | Depends on the message |
| `RecoveryRequired` | Ownership or data is unclear | Administrator, see [recovery](recovery.md) |
| `Blocked` | The configuration cannot be applied as it is | Administrator, the message says how |
| `Failing` | Infrastructure is broken: object storage, image, crash, no room for a Pod | Whoever fixes the cause. The operator keeps trying. |
| `Waiting` | A Secret, the cluster or a source does not exist yet | Nobody else once it is there |
| `Progressing` | The operator is working | Nobody |
| `Degraded` | The database works, something next to it does not | Administrator, without an outage |
| `Ready` | Everything is in order | Nobody |

### Conditions of a NeonDatabase

`True` is always good. Every condition has its own reason and message. A condition for something that is not configured is absent.

| Condition | Question |
| --- | --- |
| `Available` | Can the application connect now? Verified by a login through the Service, also while the operator is stuck elsewhere, for example because object storage is unreachable. |
| `Ready` | Is it available and is the configuration of the database applied? |
| `DataIntact` | Has Neon found no damaged data? `False` stays until a person [takes it back](#damaged-data). `Unknown` before the first answer of the safekeeper. |
| `MemorySufficient` | Did the instance get by with its memory? `False` after it was killed for it, until its memory is changed or its Pod is replaced. |
| `UsersReady` | Can every declared user log in with its access? |
| `LastBackupSucceeded` | Did the newest finished dump succeed? `Unknown` before the first one. `False` also when a dump cannot start. |
| `ContinuousArchiving` | Do commits reach object storage? `False` once a commit position has been waiting for 15 minutes. |

Damaged data, memory, users, backups and archiving do not change `Ready`. They turn the phase to `Degraded`.

`recoverableTime` is the promise behind archiving: every commit acknowledged up to then survives the loss of all local volumes. The operator notes the end of the WAL together with the time, and publishes that time once the pageserver confirms the position in object storage. It never derives it from the age of a file.

Neon archives every full 16 MiB segment of WAL and keeps it as long as its timeline exists. The operator deletes the segments that nothing reads any more, at most every five minutes and only for instances in ordinary use, see [archived WAL](recovery.md#archived-wal). It keeps all of them while the instance has a replication slot.

#### Damaged data

The pageserver reports a timeline when it cannot process its WAL or rebuild its pages. The operator reads this from the metric `safekeeper_ps_corruption_detected` and stops or repairs nothing. The log of the pageserver has the details in lines with `CRITICAL`. Restore a state from before the damage into a new `databaseID`, as a [past state or from a dump](#branches-point-in-time-recovery-and-dumps).

Neon forgets the report when the safekeeper restarts, the condition does not. If the report turned out to be harmless, restart the safekeeper and clear the conditions. The operator then checks all of them again:

```sh
kubectl patch neondatabase orders --subresource=status --type=merge -p '{"status":{"conditions":[]}}'
```

`pageserver_local_data_loss_suspected` is not used. It is also set after an ordinary replacement of the cache volume.

### Status of a NeonInstance

`phase` and `message` mean the same as for a database. `databases` lists the databaseIDs with a NeonDatabase in it. The conditions are `Ready`, which says that PostgreSQL serves the recorded timeline, and `MemorySufficient`.

### Status of a NeonCluster

```yaml
status:
  phase: Failing
  message: 'pageserver: ImagePullBackOff'
  observedGeneration: 2
  epoch: 1
  components:
    - {name: safekeeper, ready: true}
    - {name: pageserver, ready: false, message: ImagePullBackOff}
    - {name: broker, ready: true}
  conditions: []
```

`components` always lists all three, also while the operator is stuck before reaching them. The conditions are `Ready` and `ObjectStorageReachable`.

### Rules

- A message names the object and, if a person has to act, the next step. It contains no credentials and no numbers that change all the time.
- What Kubernetes reports about a Pod, such as `ImagePullBackOff`, `CrashLoopBackOff`, `OOMKilled` or that it cannot be scheduled, appears in the message and makes the phase `Failing`.
- Events are written only when the phase or a condition changes.
- `tenantID`, `timelineID` and `epoch` guard against lost registrations. They keep their place in the status across operator versions.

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
4. Ship storage authentication, branches, point-in-time recovery, logical restore and explicit data deletion.
5. Exclude sharding, arbitrary hooks and scale-to-zero from the first release. HA and automatic failover are not planned.
