# **ADR 0015: The local Postgres as a CloudNativePG cluster**

- Status: accepted
- Date: 2026-12-25

## **Context**
On kind, one Postgres pod held the Iceberg catalog, the schema registry's data, the agent's audit trail and Langfuse. The zone-outage runs only ever paused `lakehouse-worker3`, and Postgres happened to run elsewhere; losing its node would have stalled every Iceberg commit ([**chaos results**](../chaos/README.md)). Restarting the pod elsewhere was not an option either: a kind volume (local-path) lives on one node, so the pod would wait for that node to return.

On AWS these are managed services (RDS, Glue, S3) and are not affected.

## **Decisions**
1. **Postgres runs under the CloudNativePG operator** (1.31.0, chart 0.30.0), local clusters only, from its own ApplicationSet (`gitops/argocd/cloudnative-pg.yaml`). Two instances: a primary and a streaming replica, with a required zone anti-affinity. The operator promotes the replica when the primary's node fails, and runs two replicas itself (leader election, zone spread), so one on the failed node does not delay that.
2. **Two instances, not three.** Two survive one zone outage, and the laptop's memory is the limit (about 5 GiB free at rest). After a failover there is no replica until the old primary's node returns.
3. **Clients do not change.** CloudNativePG manages an extra Service named `postgres` that selects the current primary, so `postgres.data.svc:5432` keeps working, and the instances carry the `app: postgres` label the network policies select on.
4. **The Iceberg REST catalog runs two replicas** with a zone spread and a disruption budget. It holds no state; its catalog is in Postgres.
5. **The existing data was moved with `pg_dump` and `psql`,** not with CloudNativePG's import, so the chart only describes a fresh install. The move ran with the Flink job suspended, and each table was compared afterwards.
6. **SeaweedFS stays a single replica for now.** Replicating it needs three masters, a volume server per zone and filers on a shared store: a separate change, made in [**ADR 0016**](0016-replicated-local-seaweedfs.md).
7. **Clients of the data layer get timeouts.** A failed node does not refuse connections, so a client without a timeout waits until the node returns, failover or not. Flink's REST catalog client (5 s connect, 60 s socket) and the catalog's and registry's JDBC URLs (`connectTimeout=5&socketTimeout=30&tcpKeepAlive=true`) have them now. The zone-outage runs found this: without them the longest checkpoint gaps were 405 s and 375 s, with them 120 s ([**chaos results**](../chaos/README.md#the-zone-outage-with-the-postgres-primary-2026-12-25)). The agent's audit store and Langfuse got them later (2026-12-25): `ops-control` ends any store operation still running after 30 s by shutting its socket down (libpq has no read timeout), and Langfuse's Prisma URL has `connect_timeout=5&socket_timeout=60`. TCP keepalives and a server-side `statement_timeout` were tried first and did not help: a frozen server still acknowledges TCP and cannot run its own timeout.

## **Consequences**
- **One more operator to keep current**, with its own CRDs and a webhook whose certificate it generates at run time (Argo CD ignores the `caBundle`, as for Chaos Mesh).
- **About 1.2 GiB more memory** on kind: a second Postgres instance, two operator pods and a second catalog replica.
- **Scripts that ran `psql` in `statefulset/postgres` use `pg_psql`** (`local/scripts/lib.sh`), which finds the primary.
- **Replication is asynchronous.** A commit acknowledged by the primary just before its node fails can be missing on the promoted replica. Synchronous replication would need a third instance to stay writable with one zone down.
- **Monitored since 2026-12-25:** a PodMonitor scrapes each instance's exporter, and four alerts cover a missing primary, a replica that is not streaming or lags, and connection use ([**runbook**](../runbooks/postgres.md)). Disk use is not alerted on: kind's local-path volumes neither enforce their size nor report usage. One check on kind: 23 extra idle connections (81-86 of 100 in use) fired PostgresConnectionsHigh after 10 minutes; it reached Alertmanager and the ops agent, and resolved within a minute of their release. The other three were tested only with promtool.
- **The audit store's deadline applies on AWS too** (RDS), as it is in the `ops-control` code. Each store operation is a new connection, so the 5 s connect timeout already covers a server that froze between operations.
- **An image prefix leaves the admission allow list only after its last pod is gone.** During the move, removing `postgres:` in the same push as the old StatefulSet blocked the garbage collector's update of that pod, and the deletion hung until the prefix was put back.
