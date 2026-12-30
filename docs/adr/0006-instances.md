# ADR 0006 — Databases are declared, instances are derived

Status: accepted

A NeonDatabase used to be a server and a database in one, so every small application cost a Pod. Now a NeonCluster is the storage, a NeonInstance is one PostgreSQL Pod with one tenant and one current timeline, and a NeonDatabase is one database with its owner, users, dumps, endpoint and Secret. The user declares databases. The operator puts those that ask for nothing but a version into one shared instance per version, and gives the others an instance of their own.

The registry in object storage records the instances with their names and the instance of every database. It is written before the NeonInstance is created, so a recovery uses the same names and nothing moves by accident. Its schema is new and the old one is refused.

An instance created by the operator is an ordinary visible object. Applying it with `provisioning: Manual` takes it over without moving data.

## Isolation

PostgreSQL roles belong to the whole instance, and `compute_ctl` makes every role of its configuration a member of `neon_superuser`, which can read, write and connect to everything. The configuration therefore contains a single role, `neonops_admin`, whose password only the operator knows. The operator logs in with it and creates databases and owners through SQL, which also needs no restart.

An owner is an ordinary role that may create roles. PostgreSQL makes the creator of a role its administrator, so all roles below an owner belong to its database, also those of migrations. This tells the operator what to remove with a database. `CONNECT` is revoked from `PUBLIC`.

A closed database refuses all connections, and it and its roles carry a suffix. PostgreSQL renames a database only if nobody is connected, so the rename also proves that it is closed. Because a recovery can lose the last minute, an instance closes its retained databases again before it serves.

## Considered options

- **Owners in the compute configuration,** as before. They would reach all neighbours, and every new database would restart the instance.
- **Recording every role in the registry.** Migrations create roles without asking. The administrators in PostgreSQL are complete and need no upkeep.
- **Placing databases by load or size.** The user can say `memory` or `instanceRef`. A database moves only if its spec changes.
- **Resolving a taken username with a prefix.** Then the login would differ from the Secret of the user. A clear refusal is better.

## Consequences

Owners lose what `neon_superuser` gave them: `CREATEDB`, `REPLICATION` and `pg_monitor`. Logical replication as the owner is not possible. A login created by a migration needs `GRANT CONNECT`. Databases in one instance share its history, so a deleted one disappears from object storage only when the history expires after 7 days, or with the instance.
