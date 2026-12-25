# **AWS environment (ephemeral EKS)**

The same platform as the local kind cluster, on AWS in us-east-1: created for a demo, verified, and destroyed in the same session. Design decisions are in [**ADR 0007**](architecture-decisions/0007-ephemeral-eks-environment.md).

## **What Terraform creates (`terraform/envs/dev`)**

| **Area**       | **Resources**                                                                                                                                                                                                                                                                                                       |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Network**    | VPC over 3 AZs, private subnets for nodes and RDS, public subnets for one NAT gateway, S3 gateway endpoint                                                                                                                                                                                                          |
| **Kubernetes** | EKS 1.37, one spot node group per AZ (xlarge, IMDSv2 hop limit 1), add-ons: VPC CNI, CoreDNS, kube-proxy, EBS CSI, metrics-server                                                                                                                                                                                   |
| **Identity**   | IRSA roles: EBS CSI driver, Flink jobs, Spark jobs (lakehouse buckets, KMS key, `lakehouse` Glue database only)                                                                                                                                                                                                     |
| **Data**       | KMS key; S3 buckets for the warehouse, checkpoints and Athena results (SSE-KMS, TLS only, no public access); Glue database                                                                                                                                                                                          |
| **Query**      | Athena workgroup (engine v3, results encrypted, 1 GiB scan limit per query)                                                                                                                                                                                                                                         |
| **Database**   | RDS Postgres 17, db.t4g.micro, password managed by RDS in Secrets Manager                                                                                                                                                                                                                                           |
| **Images**     | ECR repositories for the seven platform images (scan on push, KMS-encrypted)                                                                                                                                                                                                                                        |
| **Ops agent**  | AgentCore Gateway (MCP, SigV4 callers); AgentCore Runtime for the agent (second apply); IRSA for ops-agent (model access, InvokeAgentRuntime), Hermes (inference profile only) and the AWS Load Balancer Controller; a Secrets Manager slot for the MCP endpoint's CA certificate ([**docs/ai-ops.md**](ai-ops.md)) |
| **Security**   | KMS image-signing key; IRSA for External Secrets and Kyverno; Grafana admin secret (write-only); TLS-only RDS parameter group; VPC CNI network policy enforcement; AWS Config recording and 9 rules while the environment exists                                                                                    |

Not in Terraform: the state bucket and budget alerts (`terraform/bootstrap`, applied once and kept), and everything inside the cluster (Argo CD deploys it from Git).

## **Run it**

Prerequisites: the bootstrap stack applied, AWS credentials for the account, Docker, `terraform`, `kubectl`, `helm`, `jq`. Copy `terraform/envs/dev/terraform.tfvars.example` to `terraform.tfvars` and put your public address in `api_allowed_cidrs`.

```bash
make aws-init
```

```bash
make aws-plan
```

```bash
make aws-apply
```

```bash
make aws-up
```

```bash
make aws-agentcore
```

```bash
make aws-smoke
```

```bash
make aws-security-test
```

```bash
make aws-ai-test
```

```bash
make aws-down
```

| **Step**                | **What it does**                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`aws-init`**          | `terraform init` with the state bucket name derived from the account id                                                                                                                                                                                                                                                                                                                                                                                                                            |
| **`aws-plan`**          | Saves a plan to `tfplan`; review it before applying                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| **`aws-apply`**         | Applies exactly the saved plan                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| **`aws-up`**            | kubeconfig (context `lakehouse-dev`), generated values, security gate (`security-scan.sh`), images pushed to ECR and signed with the KMS key (Cosign), gp3 StorageClass, then the same GitOps bootstrap as kind, plus the `ai-ops` Secrets (`aws-ai-secrets.sh`) once Argo CD has created the namespace. Credentials come from Secrets Manager through External Secrets                                                                                                                            |
| **`aws-agentcore`**     | The ops agent's AWS path (`local/scripts/aws-agentcore.sh`): TLS certificate for the MCP endpoint from a throwaway CA (its key is deleted at once; made by `aws-ai-secrets.sh`, which `aws-up` already ran), the internal NLB, an API key provider with the MCP token, and the Gateway target through VPC Lattice. Then a second `aws-plan`/`aws-apply` with `agentcore_runtime=true` creates the Runtime from the arm64 image, and `aws-values.sh` + `gitops-push` give ops-agent its ARN         |
| **`aws-smoke`**         | Argo CD apps healthy, brokers in 3 zones, Flink running with IRSA and checkpoints on S3, then events through the ingestion service and an Athena count of the Iceberg table                                                                                                                                                                                                                                                                                                                        |
| **`aws-security-test`** | Signed image admitted and unsigned image refused, External Secrets synced, RDS TLS enforced, CloudTrail/Config/Access Analyzer working, then the Kafka, network and admission suites on EKS ([**SECURITY.md**](../SECURITY.md))                                                                                                                                                                                                                                                                    |
| **`aws-ai-test`**       | The ops agent on AWS hop by hop: workloads from signed ECR images, audit store on RDS, internal NLB, Gateway target READY and tools/list through it, Runtime selftest, an alert end to end (ops-agent, Runtime, ops-control), Hermes                                                                                                                                                                                                                                                               |
| **`aws-down`**          | Stops Argo CD, deletes the platform namespaces and waits for every EBS volume to be released, `terraform destroy`, deletes this environment's CloudWatch log groups and the older local Docker images (it keeps the newest build of each app image, so each live run replaces the last; `:test` tags and untagged builds go; `PURGE_DEV_IMAGES=1` removes the newest build too), then checks for leftovers (EBS volumes, load balancers, VPC, cluster, RDS, log groups, stale local images, state) |

Images are built for `linux/amd64` on any build machine (`IMAGE_PLATFORM` in `local/scripts/lib.sh`), to match the `AL2023_x86_64` nodes and kind on an x86 host. The only exception is the agent image for AgentCore Runtime, which `aws-images.sh` builds separately for `linux/arm64`. `DOCKER_BUILD_FLAGS="--pull --no-cache"` forces a clean rebuild in the build scripts.

## **Account-specific values**

The account id, bucket names, RDS endpoint and role ARNs are not in the repository. `local/scripts/aws-values.sh` writes them from Terraform outputs into git-ignored files, which the ApplicationSets layer last:

| **File**                                                   | **Contents**                                            |
| ---------------------------------------------------------- | ------------------------------------------------------- |
| **`helm/values/generated/<env>.yaml`**                     | ECR registry, Iceberg warehouse, Flink storage, RDS URL |
| **`gitops/operators/flink-operator/generated-<env>.yaml`** | IRSA role for the Flink job service account             |
| **`gitops/operators/spark-operator/generated-<env>.yaml`** | IRSA role for the Spark job service account             |

`gitops-push.sh` force-adds them to the snapshot it pushes to the cluster's own Gitea, so they reach Argo CD without being committed. On EKS, publish changes with `make aws-gitops-push`: the plain `make gitops-push` targets the kind cluster and fails with `Failed to connect to localhost:3300` when kind is stopped.

## **Verified run (2026-10-29, dev)**

The Phase 7 run (2026-10-30, security controls on) is reported in [**SECURITY.md**](../SECURITY.md).

A single run, from an empty environment to destroyed. The environment existed for about an hour (the EKS cluster for about 35 minutes); at roughly $0.40 per hour that is under $1, plus a few cents of S3, KMS and Athena usage.

| **Step**                 | **Result**                                                                                                                                                                                                                                                               |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **`terraform apply`**    | 113 resources. The first attempt created 88 in 8 minutes, then stopped at the EKS cluster on an invalid allowlist entry (see below); the second added the remaining 25 (cluster, node groups, add-ons, IRSA) in 13m10s                                                   |
| **`aws-up`**             | 8m19s: images rebuilt and pushed, Secrets, Argo CD, Gitea, then all six Argo CD applications Synced and Healthy                                                                                                                                                          |
| **Nodes**                | 3 spot nodes, one per zone (us-east-1a, b, c; m6a.xlarge, m6a.xlarge, m6i.xlarge)                                                                                                                                                                                        |
| **`aws-smoke`**          | 13/13 checks passed                                                                                                                                                                                                                                                      |
| **Kafka**                | 3 brokers in 3 zones, `events.raw` RF=3, volumes on gp3 (brokers 20Gi, controllers 10Gi)                                                                                                                                                                                 |
| **Flink**                | Job RUNNING, IRSA role injected, checkpoints and HA metadata on S3                                                                                                                                                                                                       |
| **Pipeline**             | 5,000 events + 500 duplicate sends through the ingestion service; Athena counted 5,000 rows, 5,000 distinct                                                                                                                                                              |
| **Spark (one-off runs)** | Hourly aggregate wrote `events_hourly` (Athena sum: 5,000); maintenance rewrote the manifests (2 to 1) and committed through Glue                                                                                                                                        |
| **Restarts**             | Only the two ingestion pods, twice each at start-up while Kafka was not yet reachable                                                                                                                                                                                    |
| **`aws-down`**           | 21m17s: all PersistentVolumes released through Kubernetes, 113 resources destroyed, leftover check clean (EBS volumes, ENIs, Elastic IPs, NAT gateways, load balancers, VPC, cluster, RDS, state). The KMS key is pending deletion (7 days); the bootstrap stack remains |

### **What the run found**

- **An empty public-IP lookup produced an invalid CIDR.** `curl` in Git Bash failed its TLS handshake (exit 35) and wrote nothing, so `api_allowed_cidrs` became `["/32"]`. `terraform plan` accepted it and EKS rejected it eight minutes into the apply. The variable now has a validation rule, so a malformed CIDR fails at plan time.
- **No metrics-server on EKS.** The ingestion service's HPA needs resource metrics; without them Argo CD would report the application Degraded. Added the EKS `metrics-server` add-on.
- **Spark executors had no service account.** Only the driver used the IRSA service account; executors, which write data files, would have run without AWS credentials. The chart now sets it on executors too.
- **Flink's S3 plugin and IRSA.** The plugin bundles Hadoop 3.3.4 with AWS SDK v1, whose default credential chain omits web identity. The AWS overlay names `WebIdentityTokenCredentialsProvider` explicitly.

### **Not verified**

- Staging and prod: their overlays render and validate, but only dev was applied.
- Behaviour over time (scheduled runs on their own cron, spot interruptions, node replacement into the same zone).
- Grafana and Prometheus dashboards on EKS were not inspected beyond the applications being healthy.

## **Second run (2026-11-03, dev, with the ops agent on AgentCore)**

A single run, with the security controls on and the optional AgentCore path (Gateway and Runtime). It needed several retries, listed below; the figures are from the runs that passed.

| **Step**                | **Result**                                                                                                                                                                                                                                                                                          |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`terraform apply`**   | One run failed with two errors, then a reapply completed (38 resources): the AgentCore Gateway was refused (`kms:GenerateDataKey` not allowed for its role) and a leftover EKS log group blocked the cluster's own (see below)                                                                      |
| **`aws-up`**            | Images built, tested, scanned, pushed and signed (seven, plus the arm64 agent image); Argo CD, Gitea and 13 of 14 applications Healthy; `platform-dev` Degraded until the `ai-ops` Secrets existed, so the 30-minute wait timed out (see below)                                                     |
| **Nodes**               | Spot capacity was replaced during the run (two of the three original nodes were gone within about two hours); the platform stayed Healthy                                                                                                                                                           |
| **`aws-smoke`**         | Passed on the third attempt: 14 applications Synced and Healthy, 524 checkpoints, 5,000 events and 500 duplicate sends, Athena 5,000 rows and 5,000 distinct, 53 Iceberg snapshots                                                                                                                  |
| **`aws-security-test`** | Passed: signed image admitted, unsigned refused, secrets synced, RDS TLS enforced, CloudTrail, Config and Access Analyzer active; Kafka (10), network policy (9) and admission (15) suites                                                                                                          |
| **Runtime apply**       | One resource, 4m30s                                                                                                                                                                                                                                                                                 |
| **`aws-ai-test`**       | Workloads, Gateway (13 tools) and Runtime self-test (13 tools, `get_kafka_status` in 1.49 s) passed; the end-to-end alert was admitted, forwarded to the Runtime and recorded, but the model call returned `404` (outcome `error`)                                                                  |
| **`aws-down`**          | `terraform destroy` stopped on the security group and two subnets: two AgentCore `agentic_ai` interfaces were still attached, as on 2026-11-01. No EKS cluster, RDS instance, NAT gateway, Elastic IP, volume or load balancer was left at that point. The result of the retry is not recorded here |

### **What the run found here**

- **The Gateway still failed with `depends_on` in place.** `CreateGateway` was refused for `kms:GenerateDataKey` although its role policy existed: IAM changes take a few seconds to reach AgentCore. A `time_sleep` of 30 seconds after the policy now sits in front of the Gateway.
- **The ops agent could not start on a base `aws-up`.** The `ai-ops` Secrets (`ai-ops-internal`, `mcp-tls`) were only created by the optional `aws-agentcore` step, so four pods stayed in `CreateContainerConfigError` and the platform never turned Healthy. `aws-up` now creates them while Argo CD syncs (`aws-ai-secrets.sh`).
- **Windows reserved the smoke test's ports.** A reserved range (8002-8101) made `kubectl port-forward` fail on 8081 and 8082, hidden by the script, so the pipeline step got empty answers. `fwd` now prints the error; the fix (reserve the ports) is in the runbook's Troubleshooting.
- **EKS recreates its log group after a teardown.** The empty `/aws/eks/lakehouse-dev/cluster` came back after `terraform destroy` and the next apply failed with `ResourceAlreadyExistsException`. `aws-down.sh` now deletes it, and the AgentCore Runtime log groups.
- **A second `aws-down` died on an empty region.** After the first, partly failed `terraform destroy` the state has no outputs, and `terraform output -raw region` then prints nothing and exits 0, so the `|| echo us-east-1` fallback never ran and every later AWS call failed with `Invalid endpoint`. `aws-down.sh` and `aws-agentcore.sh down` now fall back to `us-east-1` (and to `lakehouse-<env>`) when the outputs are empty; checked against the real output-less state, not through a full rerun.
- **The AgentCore arm64 image needs the QEMU emulator** on an x86 machine; `aws-up.sh` now checks and registers it before building.
- **AWS Config reported `s3-bucket-ssl-requests-only` NON_COMPLIANT** for eight buckets. None is a `lakehouse-dev-*` bucket: they are other buckets in the account, not managed here.

### **Not verified here**

- **Anything the model does.** The end-to-end alert ended in `outcome: error` (`404` for the model): the account has no access to the Claude models in Bedrock (see [**ai-ops.md**](ai-ops.md#not-verified)).
- **The fixes made after this run:** the `time_sleep`, the `ai-ops` Secrets in `aws-up`, the log-group and image cleanup in `aws-down`, and the Docker preflight were written after the failures they address and have not been run end to end.
- **A clean teardown.** The leftover-check result of this run's `aws-down` is not recorded.

## **Third run (2026-11-13, dev, base path without AgentCore)**

A single run of the lab's Part 9, without the optional AgentCore Runtime (step 6): the account still has no Bedrock access to the Claude models. Every step passed on its first attempt. The environment existed for about two hours, mostly for screenshots 19-21.

| **Step**                | **Result**                                                                                                                                                                                                   |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **`terraform apply`**   | 162 resources, no errors; the EKS cluster took 11m20s and RDS 9m6s. The AgentCore Gateway was created after the 30-second IAM wait                                                                           |
| **`aws-up`**            | Docker preflight passed (arm64 emulator present); seven images and the arm64 agent image built, scanned, pushed and signed; all 14 Argo CD applications Synced and Healthy                                   |
| **Nodes**               | 3 spot nodes, one per zone (m6a.xlarge, m5a.xlarge, m6i.xlarge)                                                                                                                                              |
| **`aws-smoke`**         | Passed: brokers in 3 zones, `events.raw` RF=3, Flink RUNNING with 101 checkpoints, 5,000 events and 500 duplicate sends, Athena 5,000 rows and 5,000 distinct, 12 Iceberg snapshots                          |
| **`aws-security-test`** | Passed, the same checks as the second run; Config: 8 rules COMPLIANT, `eks-endpoint-no-public-access` NON_COMPLIANT (the known gap in the control mapping)                                                   |
| **`aws-down`**          | 162 resources destroyed; VPC, cluster, RDS, log groups, load balancers and state clean. Six EBS volumes were still `deleting` at the leftover check (see below); a rerun the next morning found no leftovers |

### **What the run found here (Third run)**

- **The leftover check counted volumes AWS was still deleting.** All PersistentVolumes were released and the EBS CSI driver had issued the deletes, but the six volumes (Gitea, Tempo, four Kafka) were still in the `deleting` state when the check ran, so `aws-down` reported FAIL. They were encrypted with the AWS-managed `aws/ebs` key, not the project key. The deletes were issued at 22:56; the first volume was gone after about 50 minutes, three after 70 minutes, and the last three after more than 80 minutes (the watch stopped then; all were gone the next morning). Waiting that long in the script is not practical: the check now waits 5 minutes, then reports volumes still in `deleting` as pending (not FAIL) and asks for a rerun later; any other state still fails.
- **The fixes made after the second run held:** the Gateway's IAM wait, the `ai-ops` Secrets created by `aws-up` (the platform turned Healthy without the AgentCore step), the Docker preflight, and the log-group cleanup in `aws-down`.
- **`ports.sh` stopped on EKS.** It forwarded Langfuse, the Iceberg REST catalog and the S3 stand-in, which run only on kind. It now skips a service the cluster does not have.

### **Not verified here (Third run)**

- **AgentCore and anything the model does** (step 6 skipped).
- **The new volume check** in `aws-down.sh`: written after the rerun and checked only on sample input, not through a teardown.

## **Fourth run (2026-11-24, dev, data integrity on EKS)**

A single run to check the integrity work since PR #9 (lineage, the reconciliation, replays, the Integrity dashboard) on the Glue catalog, without AgentCore Runtime (still no Bedrock access to Claude) and without `aws-security-test` or `aws-ai-test`. The environment existed from 23:14 to 02:55 UTC (3 h 41 min).

| **Step**              | **Result**                                                                                                                                |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| **`terraform apply`** | 165 resources in three applies: the first two stopped at the AgentCore Gateway (`kms:GenerateDataKey` denied)                             |
| **`aws-up`**          | First attempt stopped at the security gate (Spark image); the rerun with `DOCKER_BUILD_FLAGS=--no-cache` passed                           |
| **`aws-smoke`**       | Passed: brokers in 3 zones, RF=3, Flink RUNNING with IRSA, 5,000 events and 500 duplicate sends, Athena 5,000 rows                        |
| **Integrity checks**  | Passed except one case (a lost first offset, fixed since by ADR 0013); [**integrity results**](integrity/README.md#on-eks-2026-11-24-dev) |
| **Dashboards**        | After the fixes below, every query of Integrity, Overview and Kafka returned data                                                         |
| **`aws-down`**        | Passed in 23 minutes: 165 destroyed, no leftovers (no volume left in `deleting` this time)                                                |

### **What the run found here (Fourth run)**

- **The Gateway could not use the KMS key.** The policy allowed the key only with `kms:ViaService` (added 2026-11-14, first used now). CloudTrail shows AgentCore calling KMS itself with the role (source `bedrock-agentcore.amazonaws.com`), so the condition never matches; a longer IAM wait did not help. The condition is gone; the trust policy still limits the role to this account's Gateway.
- **A cached image layer failed the security gate.** The Spark image runs `apt-get upgrade`, but Docker reused the layer from an earlier build, before Ubuntu fixed `linux-libc-dev` (73 HIGH/CRITICAL findings). `DOCKER_BUILD_FLAGS=--no-cache` rebuilt it clean. A rebuild before an AWS run needs `--no-cache` when the base image has not changed.
- **No Spark job could start on dev.** The jobs requested 3 CPUs each, and the nodes had at most 635 millicores left to request; with no autoscaler the executors stayed `Pending`, the hourly schedules included. dev now requests 250 m per Spark pod (`helm/values/dev.yaml`).
- **Argo CD had no metrics on a fresh cluster.** The chart creates its ServiceMonitors only if the CRD exists, and on a fresh cluster the CRD comes later with kube-prometheus-stack. The Overview's Argo CD tiles were empty, and `ArgoCDAppOutOfSync` and `ArgoCDAppDegraded` had no data. This follows from the chart for any fresh install; it was seen on EKS (kind has the metrics, presumably from a later upgrade of Argo CD). `gitops-bootstrap.sh` now upgrades Argo CD once more after kube-prometheus-stack is healthy.
- **`KafkaBrokerDown` counted controllers as brokers.** AWS runs three dedicated controllers, scraped by the same job, so the count was 6 and one lost broker left 5 (the alert fires below 3). The rule and the dashboards now leave out the `controllers` pool; a promtool case covers the AWS layout.
- **"Events in, published" showed no data** after the HPA removed the pod that had taken the traffic: the counter exists only after the first event. It now falls back to 0, like the other series.
- **The replay pod copied the JobManager's IRSA variables.** EKS injects them again, with the token volume, so the pod now leaves them out (fixed before the run; replays worked on EKS).

### **Not verified here (Fourth run)**

- **AgentCore beyond creating the Gateway**, the model, Hermes, and the security and AI suites (not run).
- **The second Argo CD pass in `gitops-bootstrap.sh`.** The same command was run by hand on this cluster; a fresh bootstrap has not run it.
- **Spark jobs on dev under real load** with 250 m requests: the run had 5,000 rows.

## **Fifth run (2026-11-25, dev, Kafka bounds on EKS)**

A single run to check [**ADR 0013**](architecture-decisions/0013-reconcile-bounds-from-kafka.md) (the reconciliation's offset ranges from Kafka) on EKS, plus `aws-security-test`. No AgentCore Runtime, no `aws-ai-test` (still no Bedrock access to Claude). The environment existed from 00:13 to 04:11 UTC (3 h 58 min).

| **Step**                | **Result**                                                                                                   |
| ----------------------- | ------------------------------------------------------------------------------------------------------------ |
| **`terraform apply`**   | 165 resources in one apply (14.5 minutes)                                                                    |
| **`aws-up`**            | Third attempt passed the gate; it then timed out on `platform-dev` Degraded (below), fixed by hand           |
| **`aws-smoke`**         | Passed: brokers in 3 zones, RF=3, Flink RUNNING with IRSA, Athena 5,000 rows, 5,000 distinct                 |
| **Integrity checks**    | Passed; [**integrity results**](integrity/README.md#losses-at-the-ends-of-a-partition-on-eks-2026-11-25-dev) |
| **`aws-security-test`** | Passed: signatures, synced secrets, RDS TLS, audit; Kafka 14, network policy 9, policy 22 checks             |
| **`aws-down`**          | Passed in 21 minutes: 165 destroyed, no leftovers                                                            |

### **What the run found here (Fifth run)**

- **Docker Desktop was not running** at the first `aws-up`; the preflight stopped it before any build. Started, then rerun.
- **A new HIGH finding in the Flink job jar.** CVE-2026-77423 (a regular-expression DoS in JLine's interactive `less` viewer) in `jline-builtins` 3.9.0, shaded in `hadoop-client-runtime`. Hadoop 3.4.3 and 3.5.0 still bundle JLine 3.9.0, and the job never opens a shell, so it is an accepted risk in `.trivyignore.yaml` next to CVE-2026-77422 (expires 2027-01-31).
- **A second rollout of `ingestion-service` got stuck.** The `platform-dev` app synced before Kyverno and its CRDs were installed: the Deployment was created at 01:06, the image-signature policy only at 01:24. Kyverno then pinned the image to its digest in the Deployment template (`mutateDigest`, through autogen), which started a second rollout. With `maxUnavailable: 0` and the zone spread, the surge pod could only go to zone c, whose node had 93 % of its CPU requested. It stayed `Pending` for an hour and `aws-up` timed out. Fix by hand: the Spark operator and the iceberg-exporter (250 m) were moved to zone a (other nodes cordoned for a moment, pods deleted), and the rollout finished. Fixed since in the repository: the policies sync in wave -4 and count as healthy only once Kyverno enforces them ([**GitOps waves**](../gitops/README.md)); not yet verified on a fresh AWS install.
- **Kyverno's background scan could not read ECR** (`401 Unauthorized` in a policy-report event on the pending pod). Admission verification worked; `aws-security-test` passed the signature checks.

### **Not verified here (Fifth run)**

- **AgentCore beyond creating the Gateway**, the model, Hermes, and `aws-ai-test` (not run).
- **The Kyverno ordering fix on a fresh install.** Its health check was tested with `argocd admin settings resource-overrides health` and on kind; the ordering itself shows only on a cluster where Kyverno comes up after the platform starts syncing.
- **Spark jobs on dev under real load**: the run had 5,000 rows. The second Argo CD pass in `gitops-bootstrap.sh` ran on this fresh bootstrap (`Argo CD ServiceMonitors created`).

## **Sixth run (2026-12-24, dev, the ops agent live on AgentCore)**

A single run, the first with Bedrock access to Claude: the base environment, then the AgentCore Gateway target and Runtime, and the agent's end-to-end test with a real model call.

| **Step**                | **Result**                                                                                                                                 |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| **`terraform apply`**   | Base environment, 165 resources (run by hand; its output was not kept)                                                                     |
| **`aws-up`**            | Security gate failed on three fixable findings (below); after the fixes the gate passed, seven images pushed and signed                    |
| **GitOps bootstrap**    | 14 of 14 applications Synced and Healthy in 19 minutes, `platform-dev` included, with no manual fix                                        |
| **`aws-smoke`**         | Passed first time: brokers in 3 zones, RF=3, Flink RUNNING with IRSA, 6 checkpoints on S3, Athena 5,000 rows and 5,000 distinct            |
| **`aws-agentcore`**     | Internal NLB, API key provider, Gateway target READY                                                                                       |
| **Runtime apply**       | `-var agentcore_runtime=true`: plan 1 to add, applied in 9 min 24 s (4 min 30 s on 2026-11-03)                                             |
| **`aws-ai-test`**       | All passed. End to end: outcome `diagnosed` on AgentCore, 5 tool calls ([**ai-ops.md**](ai-ops.md#first-live-diagnosis-on-aws-2026-12-24)) |
| **`aws-security-test`** | Passed: signatures, synced secrets, RDS TLS, audit; Kafka 14, network policy 9, policy 22 checks                                           |
| **`aws-down`**          | 30 minutes: 166 destroyed; leftover checks passed (no load balancers, VPC, cluster, RDS, log groups; state empty)                          |

### **What the run found here (Sixth run)**

- **The security gate stopped the first `aws-up` before any push.** Two CRITICAL findings in `kafka-clients` 4.3.1 (CVE-2026-111108, CVE-2026-111115; fixed in 4.3.2, released 2026-10-11) in the ingestion service, and six HIGH in Ubuntu's `libc` and `passwd` packages in the exporter image: the newest `eclipse-temurin:21-jre` still shipped the unpatched versions. Fixes: `kafka-clients` 4.3.2, and the exporter image now applies Ubuntu's security updates as the ingestion image already did.
- **The GitOps publish failed on a missing Helm index.** `helm dependency build` could not open `spark-kubeflow-index.yaml` in the Helm repository cache under the Windows Temp folder (21 of 22 indexes were there). `helm repo update spark-kubeflow` restored it; the rest of `aws-up` (the GitOps bootstrap) was then run on its own.
- **GPG locked twice** (before the publish and before `aws-gitops-push`): both need a signed snapshot commit, and the passphrase cache had expired.
- **The Runtime apply took twice as long** as on 2026-11-03 (9 min 24 s).
- **AgentCore did not hold the VPC this time:** `terraform destroy` removed the subnets without waiting on `agentic_ai` interfaces.
- **11 EBS volumes were still `deleting`** when `aws-down` ended (its own message says so); a minute later all 11 were still `deleting`. A second `make aws-down` the next day found none left: every leftover check passed.
- **That second `aws-down` reported `provider lakehouse-dev-mcp-token deleted` again**, though the first run had deleted it and AgentCore listed no providers. The script trusted the delete call's exit status, and it also printed `no provider` when a delete failed. **Fixed:** it now checks with `get-api-key-credential-provider` first and fails visibly on any error other than not found; tested against the account (not found) and with a stand-in AWS CLI (deleted, delete failing, access denied).
- **Two `FailedMount` warnings on `kafka-admin`** (its secrets did not exist yet) at bootstrap; the agent reported them as unrelated. Both secrets existed and the pod was Running with 0 restarts when checked. **Fixed** after the run: Kafka and its users are in sync wave -1 with an Argo CD health check, so the toolbox starts after its secrets exist ([**gitops/README.md**](../gitops/README.md#fresh-install-ordering-found-on-the-first-from-scratch-run)).
- **The Gateway's console showed 19 invocations and a 15.8% error rate** (3 calls). Its CloudWatch metrics (`AWS/Bedrock-AgentCore`, per MCP method) put all three on `server/discover`, one per session: the MCP SDK 2.x client first probes for the 2026-07-28 protocol, the Gateway rejects the probe (counted as `UserErrors`), and the client falls back to `initialize`. All 7 `tools/call` and 3 `tools/list` calls succeeded. **Fixed** after the run: the Gateway client (`gateway_backend` in `apps/ai-ops/ops_agent/backends.py`, used by the Runtime and `aws-ai-test`) skips the probe; a unit test checks that it sends `initialize` first. Our own tool server still gets the probe, which it supports.

### **Not verified here (Sixth run)**

- **A real incident on EKS.** The end-to-end alert is the test's synthetic `KafkaBrokerDown`; no fault was injected and no proposal or Slack approval happened on AWS. Done in the [**seventh run**](#seventh-run-2026-12-24-dev-a-real-fault-approved-in-slack).
- **The Gateway fix on AWS**: checked by a unit test only; the next run's Gateway metrics should show no `UserErrors`. They did in the [**seventh run**](#seventh-run-2026-12-24-dev-a-real-fault-approved-in-slack).
- **Langfuse on AWS**: it runs only on kind, so this run has no trace there; the investigation record in RDS is the trace.

## **Seventh run (2026-12-24, dev, a real fault approved in Slack)**

A single run, 21:00 to 02:49 UTC: the first fault injected on EKS, with the agent on AgentCore, a proposal approved in Slack and the action carried out by ops-control. The fault: the compaction schedules suspended (`spark-jobs.suspend: true`, a temporary change pushed to the cluster's Git only and never committed) and steady load, until small files piled up past the alert threshold.

| **Step**                 | **Result**                                                                                                                    |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| **`terraform apply`**    | 165 resources in 16 min (the saved plan; same count as the last run)                                                          |
| **`aws-up`**             | Failed after 2 h 21 min: `platform-dev` stayed `Progressing` (two problems below); finished by hand                           |
| **`aws-agentcore`**      | Internal NLB, API key provider, Gateway target READY                                                                          |
| **`aws-smoke`**          | Passed: brokers in 3 zones, RF=3, Flink RUNNING with IRSA, Athena 5,000 rows and 5,000 distinct                               |
| **Runtime apply**        | `-var agentcore_runtime=true`: 1 added in 9 min 24 s; then `aws-values.sh` and `aws-gitops-push` (3 min)                      |
| **`aws-ai-test`**        | All passed; the synthetic alert diagnosed on AgentCore (5 tool calls)                                                         |
| **The fault**            | 100 events/s from 23:59; `IcebergSmallFilesHigh` pending at about 01:23, firing at 01:53                                      |
| **Diagnosis and action** | Below and in [**ai-ops.md**](ai-ops.md#first-approved-action-on-aws-2026-12-25): compaction approved, alert resolved at 02:00 |
| **`aws-down`**           | 24 min: 166 destroyed; leftover checks passed; `provider lakehouse-dev-mcp-token deleted` (a real one this time)              |

| **Time (UTC)** | **Event**                                                                                                        |
| -------------- | ---------------------------------------------------------------------------------------------------------------- |
| **01:53**      | `IcebergSmallFilesHigh` fired for `lakehouse.events` (over 1,000 small files for 30 minutes)                     |
| **01:54**      | Diagnosed on AgentCore Runtime in 23.4 s: schedule suspended, never compacted; proposed `run_iceberg_compaction` |
| **01:55:36**   | Approved in Slack; ops-control started `events-compaction-ops-22bccd8f`                                          |
| **01:58:10**   | Compaction done: 1,420 small files rewritten into 2, 27 manifests into 1, no failures                            |
| **02:00**      | Alert resolved (30 small files, all new commits since the compaction)                                            |

Athena afterwards: 729,480 `load.test` rows and 729,480 distinct event ids, so compacting while Flink kept committing added no duplicates.

### **What the run found here (Seventh run)**

- **The first push to the new cluster's Gitea took 55 minutes** (21:30 to 22:25). The snapshot repository is shared with kind, so a new Gitea received all 81 snapshots of the whole working tree: 21.4 MiB packed (measured afterwards against a local bare repository), almost all of it `docs/` images that Argo CD never reads. That means the port-forward moved about 7 KB/s; its throughput itself was not measured. **Fixed:** `gitops-push.sh` now snapshots only `helm/` and `gitops/` and pushes one parentless commit of it: 174 KiB for the same push.
- **Every load balancer failed with `bad certificate`.** The AWS Load Balancer Controller chart renders a new webhook CA on each render; Argo CD keeps the first Secret and the first `caBundle` (`ignoreDifferences`), but on this install they came from two different renders. The internal NLB for the MCP endpoint stayed pending for an hour, so `platform-dev` never became Healthy and `aws-up` timed out. Fixed by hand (the Secret's `ca.crt` copied into both webhook configurations, the controller pod deleted to end its backoff); the NLB got an address within a minute. **Fixed:** the bootstrap now compares them before waiting for the platform and does the same when they differ (tested with a stand-in `kubectl`, not on a cluster).
- **The Prometheus API-server proxy hangs on EKS** (`kubectl get --raw .../services/kps-prometheus:9090/proxy/...`), unlike on kind: the EKS control plane does not reach pod IPs here. A port-forward works; no script uses the proxy on AWS.
- **The agent investigated two startup alerts in the pod**, before the Runtime existed: `IcebergExporterDown` (the two tables the suspended schedules left empty) and `KafkaNoActiveController`. Investigations run in the pod until the Runtime ARN reaches the values (second apply, `aws-values.sh`, push).
- **Grafana's `Table health` panel showed raw series on EKS** instead of one row per table: its queries kept every label (`pod`, `instance`, `endpoint`, ...) and Grafana's merge joins on all of them, so series that differ in any of them do not join. Which label differed was not checked before teardown. **Fixed:** the queries aggregate to `max by (table)`, like the panels below it; a promtool unit test with two series per table that differ in `pod` and `instance` returns one row per table. On kind the new queries return one series per table; the panel itself was not viewed.
- **The Grafana admin account locked** after failed sign-ins (a saved kind password), and the correct password was refused until the lock expired.
- **The schema registry ran its two replicas in us-east-1a and us-east-1c** with the disruption budget allowing one, as the zone spread from 2026-12-24 intends.
- **The Argo CD application controller restarted twice** during the install; not investigated.

### **Not verified here (Seventh run)**

- **No events lost.** The load generator was stopped before it printed its count; 729,480 rows matches about 7,300 s at 100 events/s, but that is not a count.
- **The Kafka ordering fix on a fresh install**: no `FailedMount` events and no restarts, but the check came over an hour after the install, when events had expired.
- **The fixes on EKS**: the webhook check (stand-in `kubectl` only) and a first push to a new Gitea wait for the next run. On kind (2026-12-25), `make gitops-push` sent one parentless commit holding only `helm/` and `gitops/` (157 files) and all 13 applications synced to it, Healthy; that Gitea still holds 21.78 MiB of older, now unreferenced snapshots, so the push size to a new Gitea was not measured there. The panel's new queries are in the synced dashboard and return one series per table, labelled only `table`, against kind's Prometheus; the panel itself was not viewed in Grafana.

Screenshots: [**27, 28, 29**](lab/RUNBOOK.md#part-9-the-aws-environment-optional-costs-money) (Part 9, step 8) in the runbook.
