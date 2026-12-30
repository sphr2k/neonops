# ADR 0005 — The owner creates users through SQL, as members of two groups

Status: accepted

Applications need logins that can read, or read and write, without changing the schema. NeonOps creates them through SQL, logged in as the owner of the database. Two roles without login per database, `neonops_readonly_<database>` and `neonops_readwrite_<database>`, hold the grants and the default privileges for later tables. A user is only a member of one of them. Changing the access of a user swaps the membership, and the membership marks a role as managed by NeonOps.

The username of the owner is recorded in the registry and cannot change.

## Considered options

- **Roles in the compute configuration.** `compute_ctl` makes every such role a member of `neon_superuser`, which can read and write everything, so read-only is impossible. It would also restart the compute for each change.
- **The predefined roles `pg_read_all_data` and `pg_write_all_data`.** They would cover objects of every role, but the owner may not grant them. Granting them needs a superuser, and we do not want one reachable over the network.
- **Grants per user.** Dropping or changing a user would have to undo them one by one.
- **Allowing a new owner username.** Tried on the pinned image: Neon creates the new role and hands it the database, but the tables stay with the old role, whose login keeps working. The new role cannot manage the users either.

## Consequences

Users cannot reach objects that belong to another role than the owner. An operator from before this change refuses a registry with the new field, so it cannot be rolled back to that version.
