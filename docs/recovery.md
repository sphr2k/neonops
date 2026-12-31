# Recovery protocol

## Durability boundary

A normal restart retains local WAL. A cold restore has only the remote objects available. A successful SQL commit can precede remote persistence. Never advertise zero data loss. Report [`recoverableTime`](spec.md#conditions-of-a-neondatabase) and the last confirmed position for each database. Report unknown when evidence is unavailable. A file listing or the age of the last checkpoint alone cannot establish an RPO.

The first implementation must prove recovery through a consistent remote pageserver index and its referenced layers. Count newer archived WAL only after demonstrating continuous, valid replay through the claimed LSN on the pinned build. If the safekeeper cannot be bootstrapped consistently at that point, keep compute offline. Recovery is an integration gate, not a capability inferred from S3 support.

### Archived WAL

A segment is deleted only if it lies entirely below the lowest of four positions: `remote_consistent_lsn`, `backup_lsn` and `commit_lsn` of the safekeeper, and `remote_consistent_lsn_visible` of the pageserver. Everything below is in the layers of the remote index. A new pageserver volume, a cold attachment, a branch and a point in time read those layers, and WAL only from that position on. A replication slot may read older WAL, so an instance that has one is skipped.

Nothing is deleted if a position is missing or zero, or if the pageserver, the safekeeper or the compute does not answer. Partial segments and the timelines from before a recovery stay. They go with the [instance](spec.md#deletion). Never decide by the age of an object.

## Registry and journal

Reserve disjoint prefixes under the cluster root for `control/v1/`, `pageserver/`, `safekeeper/` and optional logical backups. Use one authoritative small JSON document per cluster under `control/v1/state.json`. Include the following fields.

| Field | Invariant |
| --- | --- |
| schemaVersion, revision, clusterID | Reject unknown schema, identity mismatch or revision regression |
| ownerID, epoch | A takeover binds a fresh installation and strictly increases the epoch |
| instances | Name maps to tenant, timeline, major version, provisioning, purpose (shared or for one database) and lifecycle state |
| databases | Stable name and ID map to the instance, the name inside PostgreSQL and lifecycle state |
| ancestors | Per instance, the timelines earlier recoveries branched from |
| source | Per branched instance, the exact timeline and LSN it starts from, recorded before creation. Blocks deletion of that timeline. |
| owner | Per database, the username all tables belong to. Another one is refused. |
| since | Per database, when it first opened. A past state before that is refused, because the history of the instance does not contain it. |
| suffix | Per database, what its name and those of its roles end with while it is closed |
| unclosed | Set if the NeonDatabase was deleted while PostgreSQL could not be reached. The names of the database stay taken until the instance has closed it. |
| old | Per database, the closed copies of earlier moves: instance, suffix, the time they served and whether they are being deleted. The entry of a deleted copy stays, because it explains which past states are gone. |
| move | Per database, the target instance and how far the move got. Recorded before the database closes. |
| claims | PVC UID per storage component in the current epoch |
| tenantGenerations | Last reserved generation per tenant, including pending attachments |
| activeOperation | Request ID, input digest, owner, phase, exact target identities and step receipts |
| completedRequests | Preserve replay protection across restarts and Git reapplication |

Create with If-None-Match star. Update using If-Match with the ETag read for this revision. Require consistent reads, listing and conditional writes from the backend. Test them against an isolated prefix before adoption. On conflict reload and replan. On timeout read back the exact revision and payload before continuing. Reject unresolved outcomes. Store no credentials. Define a bounded journal archival policy before supporting unbounded operation history.

Persist intent before an external effect. Inspect the result, persist confirmation, then advance. A process may die between any two steps. If inspection cannot distinguish success from non-execution, block with RecoveryRequired. Never expire an unresolved operation by TTL. An existing incomplete operation must be reconciled or explicitly resolved before unrelated work can start.

## Three different starts

| Evidence | Decision |
| --- | --- |
| Create, verified empty root, no prior local ownership | Conditionally reserve registry and initial identities |
| Same installation, matching registry and known volumes | Resume interrupted work or restart using existing storage |
| Same installation, only the pageserver claim is gone | Replace the cache volume and attach at a higher generation, keep epoch and timelines |
| Foreign owner, lost identity, missing safekeeper claim or inconsistent generation | Block ordinary reconciliation and request recovery |
| Recover, fenced prior owner, matching epoch and intact remote evidence | Run the cold attachment protocol |
| Missing state with existing runtime objects, ambiguous reads or absent required timeline | Stop without initializing or overwriting anything |

### Lost node

Pageserver, safekeeper and compute Pods stay on a node that is `not-ready` or `unreachable`, for as long as that lasts. Kubernetes would otherwise evict them after five minutes. That does not help: a local volume cannot move, and the operator starts a replacement only after the old Pod is gone, which a node without connection cannot confirm. The Service of a database accepts no new connections during that time. When the node returns, the same processes continue. `kubectl drain` works as before. Broker and operator are Deployments, keep the default and move to another node.

A node that never comes back is retired by hand:

1. Switch the machine off and make sure that it stays off. Only this fences the old processes. Everything below merely removes objects from Kubernetes.
2. Tell Kubernetes. It then deletes the Pods, and the operator creates new ones. Deleting the Node object has the same effect. The effect must be `NoExecute`.

   ```sh
   kubectl taint node <node> node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
   ```

3. If a volume was on that node, its new Pod stays `Pending`. For the pageserver, delete its claim, the operator fills a new one. For the safekeeper, submit a [Recover request](spec.md#bootstrap-intent).

If the machine is repaired, remove the taint once it has booted again.

The first operator version with this behavior restarts every storage and compute Pod once.

### Cold attachment

1. Withdraw SQL routing. Independently fence old compute, storage processes and the prior controller. For a destroyed host verify termination. For a partitioned host isolate power or access to clients and storage, including prior credentials. If exclusion cannot be established, stop. A Lease, Pod deletion, higher generation or successful CAS alone is insufficient.
2. Validate cluster identity, request, prior epoch and registry schema. Reserve the takeover by CAS. Preserve pending intents and their source, candidate and rollback mappings. Resume a matching takeover without allocating a second epoch.
3. Inspect **all** required remote timelines before attaching any missing tenant. Check index identity, referenced layers and recovery bounds. Use fresh claims for replacement storage. Preserve surviving claims for diagnosis. Start broker and storage components in the tested bootstrap order with application traffic disabled.
4. For each absent tenant durably reserve a generation greater than every known prior reservation. Reject unexpected existing generations. Apply the recorded generation to the pageserver and wait through Attaching and Activating. Verify Active, actual generation and all expected timelines. After a lost response inspect first and reuse the same reservation. Then branch every instance: reserve a new timeline ID, create it from the last record of the old timeline and make it the instance's timeline when the request is confirmed. The old timeline cannot be written again. After a crash under load its remote end lies inside the WAL stream, the previous record is unknown and PostgreSQL refuses to start in read-write mode. A branch may start there, and its own ID keeps new WAL apart from the archived WAL of the lost safekeeper.
5. Confirm the request durably once every instance has an active branch. On interruption resume from evidence. Never create an empty root to satisfy a missing timeline.
6. Create the recorded `Auto` instances under their old names and wait for the `Manual` ones from Git. Rebuild compute configurations from the recorded mappings. In each instance verify the identity and close the retained databases. Then verify application credentials and SQL per database and open its Service. A failed verification keeps that endpoint closed and reports the failed step.

### Finite operations

Give each Job a deterministic name derived from operation and step IDs. Record the expected input digest and a durable outcome receipt. Disable automatic retry for non-repeatable operations. Duplicate execution remains possible, so enforce idempotency at the target or isolate a fresh candidate and discard ambiguous attempts. Never retry a partially imported dump against the active database. Delay Job cleanup until the receipt is durable.

SQL preparation and logical backups use network access. Only offline volume work needs an exclusive PVC handoff. Stop the owner, verify termination and volume release, complete the Job, verify release again and restore the owner. A recovery compute that serves multiple steps remains a Pod for the duration.

### Limits

Loss of the registry and all independent backups is outside automated recovery. Object storage replication alone does not protect against accidental deletion or corruption. Protect registry history and keep independent backups. Do not apply age-based deletion rules to live Neon layers.

## A move interrupted

The registry says what a [move](spec.md#moving-a-database) does next. The database serves in its old instance until the registry switches, and in the new one afterwards.

| Interrupted | Afterwards |
| --- | --- |
| Before the database closes | It serves. The checks run again. |
| While it closes or the Job runs, operator restart | The operator resumes at the same step. The Job goes on without it. |
| While the Job runs, an instance is replaced or the Job fails | The old database opens, the move is `MoveFailed` and waits for a person. |
| After the copy, before it is in object storage | The operator goes on waiting, then switches. |
| Whole cluster lost before the switch | The old database opens after the recovery. The move starts again from the beginning. |
| After the switch | The new instance has everything, because the switch waited for object storage. |
| While the old copy is deleted | The database serves. The registry recorded the deletion first, and it goes on. |

## Moving from an older registry

Releases without NeonInstance ran one PostgreSQL server per database and wrote another registry schema. It is not converted. The data moves through a dump into a new cluster with its own prefix:

1. With the old release, schedule a [`backup`](spec.md#branches-point-in-time-recovery-and-dumps) outside the cluster prefix if there is none. Stop writes and wait for a dump that is newer.
2. Update NeonOps. The old NeonCluster and its databases report `UnsupportedRegistry` and keep running untouched, also their scheduled dumps. Do not restart the old pageserver now, it could not attach its tenants.
3. Create a second NeonCluster with a new name, `clusterID` and prefix. In it create a NeonDatabase with a new name, `postgresVersion` 18 or 19 and `source` set to the old `databaseID` and the `dumps` location. The PostgreSQL database gets the name of the new `databaseID`, which may be the old one because the registry is a new one. The username of the owner must be unique in the instance.
4. Check the data and point the applications to the new connection Secret.
5. Delete the old NeonDatabase with `deletionPolicy: Retain` and the old NeonCluster, then their claims and the old prefix by hand. The old resources wait for a working cluster; remove their finalizer.

Until step 5 the way back is the old release of NeonOps, which continues the old cluster as it was.
