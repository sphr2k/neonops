# Acceptance plan

`mise run e2e` runs the release gate on disposable kind clusters with Cilium, and RustFS outside Kubernetes. Run destructive scenarios only in disposable clusters with isolated buckets, credentials and volume identities.

## Release gate

Use the real pinned images, with one instance on each supported PostgreSQL major, a Kubernetes cluster with dynamic provisioning and an independent S3 endpoint. Test against the one provider in use. Record image digests, Kubernetes and CSI versions, backend, request IDs, timings, SQL evidence and LSNs. Redact credentials.

| Scenario | Required observation |
| --- | --- |
| GitOps bootstrap | Apply resources in reverse order, then reapply. One tenant and timeline, stable Service and usable application login. No user-authored claims. |
| Ordinary restart | Delete a compute Pod and restart each storage Pod gracefully. Keep PVC identities, mappings and committed marker rows. No cold takeover. |
| Lost cache | Delete only the pageserver claim after a commit. No commit is lost, epoch and timelines stay the same. |
| Archived WAL | After loading more data than the pageserver volume holds, the full segments of that load disappear from object storage. The scenarios after it still return the same data. |
| Total loss | Pass the [recovery drill](#whole-cluster-recovery-drill) on a pageserver volume smaller than the database. |

## Safety behavior

The implementation must behave this way because each case can destroy data. These are not separate release gates.

| Scenario | Required observation |
| --- | --- |
| Storage outage | Return 403, timeout and partial listings. No initialization, replacement mapping or false recovery success. |
| Concurrent ownership | Race two installations against an empty prefix. Exactly one registry reservation succeeds. Replaying Git from a foreign installation cannot attach. |
| Lost response | Interrupt after intent, successful CAS, Neon attachment and receipt write in separate runs. Resume the same step or block on uncertainty. No duplicate tenant or generation allocation. |
| Missing index | Remove one required timeline index from a fixture with two databases. No partial cold attachment, empty replacement or public endpoint. |
| Network partition | Leave the old writer running and isolate its node from Kubernetes. Verify the replacement stays blocked without fencing. |
| Prune and reapply | Remove a database CR. Retain its claims and remote objects. Reapplication cannot allocate a replacement identity silently. |
| Unsupported update | Reject an incompatible version, such as data of a PostgreSQL major without an image, before stopping healthy workloads. |
| Identity drift | Supply an unexpected attached generation, claim UID or input digest. Block and identify the mismatch. |

## Whole-cluster recovery drill

1. Create two databases. Write distinct marker rows, record each tenant and timeline ID, then capture a SQL WAL position after each commit.
2. Wait until remote evidence covers both positions with a bounded timeout. Use no manual checkpoint. Record elapsed time separately from restore duration.
3. Destroy the disposable cluster, including etcd, local caches, compute configuration, pageserver and safekeeper claims. Preserve only Git, external credentials and the remote prefixes. Verify the old installation is fenced.
4. Recreate Kubernetes, install NeonOps, restore Secrets and apply the original manifests. Assert that an existing registry blocks fresh initialization. Submit the [takeover request](spec.md) with the observed prior epoch.
5. Verify higher attachment generations, original tenant IDs, timelines branched from the original ones, correct distinct SQL rows and successful application login. Replay the request and verify unchanged epoch and identities. Then lose and recover the cluster a second time.
6. Repeat with continuous writes and abrupt loss without waiting for upload. Compare acknowledged transaction markers recorded externally against the recovered set. Report missing commits and recovery duration. Fail if any marker within the claimed durable boundary is missing or the recovered history is inconsistent.

## Access, branches and restore

| Scenario | Required observation |
| --- | --- |
| Storage access | Without a token the management APIs and the data ports refuse, `/metrics` answers. A Pod outside the cluster's components cannot reach the broker or the internal compute port. |
| Branch | Contains every acknowledged commit. Parent and child diverge without affecting each other. |
| Point in time | Contains the last commit before the requested time and none after it, also for a time before a branch or recovery. |
| Shared instance | Two databases in one instance cannot reach each other. Adding, changing and deleting one does not restart it or touch the other. |
| Placement | One database has an instance of its own, one is in an adopted instance. All keep their instance names after a total loss. |
| Major upgrade | From 18 to 19 with a failed copy first, after which the old database serves again and nothing is retried. Then no acknowledged commit is lost, and roles, passwords, privileges and sequences are kept. The neighbours are not restarted. Record the interruption. |
| Refused move | Downgrade, taken name, missing extension and unknown instance are refused while the database serves. |
| Interrupted move | It completes after a restart of the operator and after a total loss during the copy. |
| Move back | It does not collide with the closed copy. A point in time before the move comes from the old instance. |
| Previous copy | With `0d`, an `Auto` instance that holds only the old copy disappears with its objects. In an instance with other data only the copy is dropped, also next to the live database that moved back. The neighbours, their old copies and the database keep their data. |
| Neighbours of a branch | They and their roles are gone from the branch before its Service opens. |
| Users | ReadOnly and ReadWrite can do what the [specification](spec.md#users) says, also on later tables. Changes need no restart. A broken user leaves the database `Ready`. |
| Users of a branch | The logins of the source are refused unless the branch declares them. |
| Owner | A new password works without a restart. Another username is blocked. |
| Failed dump | `LastBackupSucceeded` is False and the phase `Degraded`. The database stays `Ready`. |
| Dump | Contents equal the source at the time of the dump, also in a newer PostgreSQL major. The Service opens only after the import. |
| Deletion | `Delete` waits for dependent branches, then removes the database, and with the last one the remote objects of its instance only. |
| Total loss | Branches survive the recovery drill with their own history. |
