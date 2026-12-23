# ADR 0003 — Journal external effects and authorize takeover explicitly

Status: proposed

## Context

GitOps can apply identical resources in two clusters. A replacement operator may see an apparently idle bucket while the old installation still accepts SQL. A crash can also occur after an external API succeeds and before status is written.

## Decision

Serialize operations per cluster through the [remote journal](../recovery.md). Bind each request ID to an input digest. Record intent before effects and verify results before confirmation. Require a fresh takeover request, expected prior epoch and independent exclusion of the old installation before cold recovery. Reserve each higher attachment generation durably before calling Neon.

## Alternatives and consequences

Automatic attach on finding an existing prefix makes an accidental second installation dangerous. A Kubernetes Lease coordinates reconcilers only inside one cluster. An object-store conditional write protects a metadata revision but cannot disconnect a running compute. Job completion alone cannot prove exactly-once execution.

Recovery continues each database on a branch of its old timeline, so timeline IDs change while tenant IDs and names stay. Normal restart remains automatic. A disaster requires an explicit administrative action that can be delivered through Git. Unknown outcomes block affected mutations until inspected. Future automated takeover needs an independently enforceable fencing mechanism and a partition test.
