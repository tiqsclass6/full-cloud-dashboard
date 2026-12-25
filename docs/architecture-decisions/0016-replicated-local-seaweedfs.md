# **ADR 0016: A replicated local SeaweedFS**

- Status: accepted
- Date: 2026-12-25
- Supersedes: the single-node mode in [**ADR 0002**](0002-seaweedfs-as-local-s3.md) and decision 6 of [**ADR 0015**](0015-local-postgres-on-cloudnative-pg.md)

## **Context**
On kind, one `weed server -s3` pod held the Iceberg warehouse, the Flink checkpoints and HA metadata, the Spark event logs and Langfuse's objects. Its volume (local-path) is tied to one node, so losing that node would stop every Iceberg commit and every Flink checkpoint until the node returned. After [**ADR 0015**](0015-local-postgres-on-cloudnative-pg.md) it was the last single-replica part of the local data layer. On AWS this is S3 and is not affected.

## **Decisions**
1. **SeaweedFS runs as separate components across the three zones**, from the `local-data` chart's own templates (not the upstream chart, which carries many components this setup does not use):
   - three masters (Raft), one per zone;
   - three volume servers, one per zone, each its own rack;
   - two filers serving S3 behind the existing `s3` Service, so clients do not change.
2. **Two copies of every object, in different zones** (replication `010`). Writes need both copies, so a third volume server is required: when one zone is down, volumes paired across the other two stay writable. With two servers, losing either would make every volume read-only.
3. **The filers keep their metadata in Postgres** (the `postgres2` store, database `seaweedfs`), the CloudNativePG cluster from ADR 0015. Both filers see the same files at once; per-filer stores sync in the background, and a file just written through one filer could be missing on the other. The cost: S3 metadata is unavailable while Postgres fails over.
4. **Databases are declared as CloudNativePG `Database` resources** instead of bootstrap SQL, so a database added later (here `seaweedfs`) also appears on a running cluster. They are kept when the resource is deleted.
5. **SeaweedFS 4.57**, from 4.30. Nothing is upgraded in place: the new cluster started empty.
6. **The data was copied, not re-created**: Flink suspended with a savepoint, each bucket synced through a pod with the AWS CLI, then every object compared (size and MD5, or a full download for multipart uploads) before the `s3` Service moved.

## **Consequences**
- **Eight pods instead of one** (3 masters, 3 volume servers, 2 filers).
- **S3 now depends on Postgres.** A Postgres failover pauses S3 metadata too. The `postgres2` store has a fixed 30 s connect timeout and no read timeout of its own, so a query on a connection to a failed primary can wait until TCP gives up.
- **Replicas are not repaired automatically.** SeaweedFS does not re-replicate a volume whose copy is missing; a node that returns brings its copies back, but a lost disk needs `volume.fix.replication` in `weed shell`.
- **The new image enables listeners this setup does not use** (an Iceberg REST catalog on 8181, a Lance server on 9101); the filers turn them off.
- **The old volume `data-seaweedfs-0` is kept** until it is deleted by hand.
- **Verified once on kind** ([**chaos results**](../chaos/README.md#the-zone-outage-with-a-replicated-seaweedfs-2026-12-25)): a zone outage that took the Raft leader, a volume server and a filer passed with every event exactly once and a 110 s longest checkpoint gap; a cold start of kind brought SeaweedFS back in 77 s.
