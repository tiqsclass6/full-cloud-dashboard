# **Runbook: local Postgres (CloudNativePG)**

Alerts from `helm/charts/observability/rules/postgres.yaml`, for the local CloudNativePG cluster in `data` ([**ADR 0015**](../architecture-decisions/0015-local-postgres-on-cloudnative-pg.md)). It runs a primary and an asynchronous streaming replica in another zone, and `postgres.data.svc` follows the primary. On AWS the databases are on RDS, which these alerts do not watch.

Clients, one database each: the Iceberg REST catalog (`iceberg`), the schema registry (`apicurio`), the SeaweedFS filers (`seaweedfs`), `ops-control`'s audit store (`platform`, schema `ops`) and Langfuse (`langfuse`). `pg_psql <db>` in `local/scripts/lib.sh` runs psql on the primary.

## **PostgresPrimaryUnavailable**

**Meaning:** Postgres instance pods exist, but for 3 minutes none of them answers as a primary.
**Impact:** nothing can write. Flink's Iceberg commits stall on the catalog, S3 writes stall on the filers' metadata, the registry cannot register schemas, and `ops-control` cannot record proposals or approvals.
**Diagnose:**

- **What the operator is doing:** `kc -n data get cluster postgres -o jsonpath='{.status.phase}{"\n"}{.status.currentPrimary} -> {.status.targetPrimary}{"\n"}'`. A phase such as "Failing over" means a promotion is under way.
- **Where the instances run:** `kc -n data get pods -l cnpg.io/cluster=postgres -o wide` and `kc get nodes`. A primary on a NotReady node is the usual start of a failover.
- **The operator's view:** `kc -n cnpg-system logs deploy/cnpg-cloudnative-pg --since=15m | grep -i -E "failover|promot|error"`.

**Common causes:**

- **Both instances' nodes are down**, or the replica was not streaming when the primary failed (see PostgresReplicaNotStreaming). There is nothing to promote until a node returns.
- **The operator is not running** (both replicas unavailable), so no one promotes the replica: `kc -n cnpg-system get pods`.

**Agent:** `none` while the operator reports a failover in progress, otherwise `escalate`. Never `restart_pod` on an instance: deleting the primary's pod forces another failover, and deleting the replica's removes the only promotion target.

## **PostgresReplicaNotStreaming**

**Meaning:** the primary has had no streaming replica for 10 minutes.
**Impact:** losing the primary's node now would stop Postgres until that node returns. The primary's replication slot also keeps WAL for the missing replica, so `pg_wal` grows (on kind the 2Gi volume size is not enforced; on a real volume it would fill).
**Diagnose:** `kc -n data get pods -l cnpg.io/cluster=postgres -o wide` and the replica's log: `kc -n data logs <replica> -c postgres --since=15m | grep -i -E "error|fatal|rewind"`.
**Common causes:**

- **The replica's node is down.** The alert clears once the node returns; a former primary rejoins with `pg_rewind` in about a minute ([**chaos results**](../chaos/README.md#the-zone-outage-with-the-postgres-primary-2026-12-25)).
- **The replica pod stays unready on a node that has returned.** One chaos run left the kubelet on a resumed node never running the pod's startup probe; deleting the pod fixed it.

**Agent:** `restart_pod` for the replica's pod only when it is unready on a Ready node (the second cause), `none` while its node is down, otherwise `escalate`. Never the primary's pod.

## **PostgresReplicationLagging**

**Meaning:** the replica streams, but has been more than 60 seconds behind in applying WAL for 10 minutes.
**Impact:** replication is asynchronous, so a failover now would lose the commits the replica has not applied.
**Diagnose:** `pg_psql postgres -c "select application_name, state, write_lag, flush_lag, replay_lag from pg_stat_replication"`. A small `write_lag` with a large `replay_lag` means the replica receives WAL but applies it slowly: look at its node's CPU and disk (the kind nodes share one disk).
**Agent:** `none` if the lag is falling, otherwise `escalate`.

## **PostgresConnectionsHigh**

**Meaning:** more than 80% of `max_connections` (100) on an instance have been in use for 10 minutes.
**Impact:** at the limit Postgres refuses new connections. Pools that grow on demand fail first: the SeaweedFS filers (up to 10 each) and Langfuse; `ops-control` opens a connection per operation.
**Diagnose:** `pg_psql postgres -c "select datname, application_name, state, count(*) from pg_stat_activity group by 1, 2, 3 order by 4 desc"`. On 2026-12-25 the primary had 62 in use: 44 from the schema registry's two replicas, 13 from the SeaweedFS filers, 2 from the catalog, plus the metrics exporter and the replica.
**Fix:** shrink the largest pool, or raise `max_connections` under `spec.postgresql.parameters` of the Cluster in `helm/charts/local-data/templates/postgres.yaml` (CloudNativePG then restarts the instances one at a time, the primary last).
**Agent:** `escalate`; both fixes are configuration changes.
