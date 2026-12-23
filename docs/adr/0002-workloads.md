# ADR 0002 — Direct singleton Pods, explicit claims and finite Jobs

Status: proposed

## Context

A storage Pod can need a deliberate pause while the operator verifies ownership or hands a volume to maintenance. A compute must remain absent until its timeline is usable. The first release has no replica fleet to roll through.

## Decision

Manage pageserver, safekeeper and writable compute Pods directly. Give storage Pods stable names, independent retained claims and internal Services. Use a Deployment for the broker. Use Jobs for bounded tasks and an isolated Pod for a temporary SQL server. See the [ownership table](../architecture.md).

## Alternatives and consequences

A single-replica StatefulSet handles replacement and stable claims well. It can support offline maintenance by scaling to zero and waiting for termination. OnDelete controls template rollout only. With direct Pods one reconciler controls object recreation and maintenance sequencing. The cost is custom handling of evictions, immutable Pod fields, upgrades, orphan detection, claim reuse and controller downtime.

Direct Pod ownership does not control every container restart. Kubelet may restart a failed process inside a surviving Pod. Startup must be safe with existing configuration. For exclusive maintenance ensure the previous process has stopped. A Service selector change alone leaves existing connections open. Never force-delete a partitioned writer as proof of fencing.

Revisit StatefulSets if lifecycle gates become unnecessary or custom replacement logic becomes the dominant failure source.

References: [StatefulSets](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/), [forced deletion](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/), [Jobs](https://kubernetes.io/docs/concepts/workloads/controllers/job/).
