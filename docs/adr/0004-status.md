# ADR 0004 — One phase for people, one condition per question

Status: accepted

The first version reported `Ready`, `Progressing`, `Degraded` and `RecoveryRequired`, all filled from the first error of a reconcile. The last three excluded each other, so they were a phase in disguise. A failing backup was invisible, and an outage of object storage marked a running database as not ready.

We report a `phase` with a message for people, and conditions with their own reason for one question each. `Available` says whether the application can connect, `Ready` also whether the configuration is applied. Backups and archiving have their own conditions and leave `Ready` alone, so a broken dump does not hold back a deployment that waits for the database.

## Considered options

- **Conditions only,** as the Kubernetes API conventions recommend. `kubectl get` then cannot say in one word who has to act. The phase is derived and nothing may depend on it.
- **The status of CloudNativePG.** We took its phase, its list of objects with a message and the names `ContinuousArchiving` and `LastBackupSucceeded`. We left out the internal bookkeeping of the operator, which makes up most of its fields.
- **Backups as part of `Ready`.** One condition for everything, but a dump that fails at night would look like an outage.

## Consequences

`Progressing`, `Degraded`, `RecoveryRequired` and `recoverableLSNTime` are gone and `recoverableLSN` moved to `recovery`. There is no transition period.
