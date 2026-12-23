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

## Source reuse

NeonOps may copy and adapt Apache-2.0-licensed CloudNativePG (CNPG) source and tests. Start with a local Go package implementing the [workload contract](../spec.md#workload-lifecycle). Importing a suitable public Go module is optional. Extracting a separate reusable module is also optional. Neither is required to implement this decision.

CNPG's [machinery project](https://github.com/cloudnative-pg/machinery) hosts reusable packages. Check an existing package's API and dependency cost before importing it. Keep CNPG cluster types and PostgreSQL-specific bootstrap policy out of the workload interface. Go's internal package rules prevent directly importing CNPG's internal controller from NeonOps.

### Implementation map

References are pinned to [CNPG f3cdc4533e1c](https://github.com/cloudnative-pg/cloudnative-pg/commit/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c). These are candidates for reuse. The design commit includes no CNPG implementation code.

| Concern | Source | Application in NeonOps |
| --- | --- | --- |
| Pod observation | [IsPodReady](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/utils/pod_conditions.go#L57), [IsPodActive](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/utils/pod_conditions.go#L74), [IsPodStuckTerminating](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/utils/pod_conditions.go#L115) | Copy small predicates where their semantics fit. Keep termination and fencing decisions separate. |
| Volume references | [IsUsedByPodSpec](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/reconciler/persistentvolumeclaim/resources.go#L55) | This helper checks that **all** supplied claims appear in the spec. For exclusive access check each claim against every potential consumer. |
| Pod construction | [podspec.New](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/podspec/builder.go#L36) | Adapt builder operations to Kubernetes PodTemplateSpec if multiple workload types need them. CNPG uses its own template type. |
| Replacement | [ComparePodSpecs](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/specs/podspec_diff.go#L38) and [comparison tests](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/specs/podspec_diff_test.go#L34) | Compare owned fields after defaulting. Do not copy exceptions for CNPG bootstrap containers. Test meaningful command and mount changes. |
| PVC lifecycle | [classifyPVC](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/reconciler/persistentvolumeclaim/status.go#L245) and [MarkPVCReadyForCompletedJobs](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/reconciler/persistentvolumeclaim/status.go#L143) | Derive state from Pods, Jobs and claims. Replace PGDATA assumptions with recorded claim identities and step receipts. |
| Reattachment | [ensureInstancesAreCreated](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/internal/controller/cluster_create.go#L1593) and [Pod creation](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/internal/controller/cluster_create.go#L1665) | Study waiting for terminating claims and reusing existing volumes. Gate replacement on the NeonOps journal and fencing rules. |
| Finite work | [CreatePrimaryJob](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/specs/jobs.go#L435) | Adapt Job construction and ownership. Supply operation-specific commands and credentials. |
| Regression tests | [resizing claim without a Pod](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/reconciler/persistentvolumeclaim/status_test.go#L302) and [completed Jobs](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/pkg/reconciler/persistentvolumeclaim/status_test.go#L447) | Check that a filesystem resize needing a remount can progress and that an unfinished Job cannot hand off a claim. |

### Copying checklist

- Check the exact file's license and any third-party material against the [upstream license](https://github.com/cloudnative-pg/cloudnative-pg/blob/f3cdc4533e1c61d835fc212c81e4c534ea20ed6c/LICENSE). Apply the same review to tests.
- Preserve relevant copyright, patent, trademark and attribution notices. Mark modified files prominently as changed by NeonOps. Record the upstream path and commit alongside adapted code for future review.
- Include the [Apache 2.0 license](../../LICENSE) in distributions and carry forward applicable upstream NOTICE attributions when present.
- Run adapted tests against the NeonOps workload contract. Document intentional semantic differences when importing fixes.
