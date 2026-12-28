# Cluster Discovery & Authentication

## Selecting Clusters

Filters are [CEL](https://cel.dev) expressions. `clusterFilter` selects clusters, both of the kubeconfig and of [discovery](#cluster-discovery). `accountFilter` and `regionFilter` (AWS only) belong to a discovery source and select which accounts and regions to search, which saves requests and avoids errors where the necessary permissions are missing.

```yaml
clusterFilter: cluster.tags["env"] in ["prod", "staging"] && !cluster.context.matches("sandbox")
```

| Variable | Value |
|---|---|
| `cluster.context`, `cluster.server` | Context name (`_icekube_cluster`) and API server address |
| `cluster.name` | Name in the cloud, or of the cluster entry in the kubeconfig |
| `cluster.provider` | `eks`, `gke` or `aks` |
| `cluster.id`, `cluster.account`, `cluster.location` | ARN or resource ID; account, project or subscription; region or zone |
| `cluster.resourceGroup` | AKS only |
| `cluster.createdAt` | Timestamp, e.g. `cluster.createdAt > timestamp("2025-01-01T00:00:00Z")`; 1970 if unknown |
| `cluster.tags` | Tags or labels of the cluster |
| `account.provider`, `account.id`, `account.name` | As above; `account.id` is the project ID or subscription ID |
| `account.email` | AWS only |
| `account.paths` | AWS: paths of organizational units, e.g. `account.paths.exists(p, p.contains("/ou-abcd-12345678/"))`. Google Cloud: `folders/NUMBER` and `organizations/NUMBER` above the project |
| `account.tags` | Tags of the AWS account or Azure subscription, or labels of the project |
| `region.name` | e.g. `us-east-1` |

Tags of AWS accounts, and names and labels of Google Cloud projects found through `scopes`, take a request per account. Without `scopes`, `account.paths` takes one per folder that has projects. icekube only makes those if `accountFilter` uses them.

- To select from a list, use `in`, e.g. `cluster.context in ["prod-a", "prod-b"]` or `!(account.id in ["111111111111"])`.
- A missing tag is an empty string, so `cluster.tags["env"] != "prod"` also selects clusters without that tag. Use `"env" in cluster.tags` to tell the difference.
- Everything except `context`, `name` and `server` comes from the metadata that discovery adds, and is empty for clusters of other kubeconfigs.
- Misspelled variables and wrong types are errors at startup. If an expression fails for a single cluster, such as `int()` of a tag that is not a number, the cluster stays as it was and the error is logged.
- **A cluster that is no longer selected counts as removed**, for example after its tag changed: its objects are marked as deleted after `removalGrace`.

---

## Cluster Discovery

`icekube discover` finds EKS, GKE and AKS clusters and writes a kubeconfig for them to a ConfigMap. The chart runs it as a CronJob with `discovery.enabled`. Each provider has a list of sources, with one entry per organization, account or tenant, and each entry can use its own identity:

```yaml
discovery:
  enabled: true
  eks:
    # All accounts of an organization: roleARN lists the accounts, accountRole is assumed in each.
    - roleARN: arn:aws:iam::111111111111:role/icekube
      accountRole: icekube
      accountFilter: account.tags["env"] == "prod" && account.id != "111111111111"
      regionFilter: region.name.startsWith("us-") || region.name.startsWith("eu-")
    # A single account of another organization.
    - roleARN: arn:aws:iam::222222222222:role/icekube
      externalID: example
      regions: [us-west-2]
  gke:
    - scopes: [organizations/123456789]
    - projects: [other-org-project]
      impersonateServiceAccount: icekube@other-org-project.iam.gserviceaccount.com
    - accountFilter: account.tags["env"] == "prod" # of all visible projects
  aks:
    - tenantID: 00000000-0000-0000-0000-000000000001
    - tenantID: 00000000-0000-0000-0000-000000000002
      subscriptions: [00000000-0000-0000-0000-000000000003]
```

Each entry can either list exactly what to use, or find it and optionally filter it:

| Provider | Listed | Found, if there is no list | Filter |
|---|---|---|---|
| `eks` | `accounts` (IDs, with `accountRole`) | With `accountRole`, all active accounts of the organization, or else only the account of the identity | `accountFilter` |
| | `regions` | All regions enabled in the account | `regionFilter` |
| `gke` | `projects` (IDs) | Projects with clusters in `scopes`, or without those all projects that the identity can see | `accountFilter` |
| `aks` | `subscriptions` (IDs) | All subscriptions that the identity can see | `accountFilter` |
| all | `clusters` (ARNs or resource IDs) | All clusters in the above | [`clusterFilter`](#selecting-clusters), for all entries |

Clusters listed by ID are read directly, without permission to list anything:

```yaml
discovery:
  eks:
    - accountRole: icekube # optional, assumed in the account of each cluster
      clusters: ["arn:aws:eks:us-east-1:222222222222:cluster/prod"]
  gke:
    - clusters: [projects/my-project/locations/us-central1/clusters/prod]
  aks:
    - clusters: [/subscriptions/ID/resourceGroups/GROUP/providers/Microsoft.ContainerService/managedClusters/prod]
```

Such an entry cannot also search accounts or regions, but other entries of the same provider can.

| Provider | Context name (`_icekube_cluster`) | Permissions of the identity |
|---|---|---|
| `eks` | `<partition>/<account>/<region>/<name>` (`aws/...`, `aws-cn/...`, `aws-us-gov/...`) | `eks:DescribeCluster`; without `clusters`, `eks:ListClusters`; without `regions` either, `account:ListRegions`; with `accountRole`, `sts:AssumeRole` on those roles and, without `accounts` and `clusters`, `organizations:ListAccounts`, plus `organizations:ListTagsForResource` if `accountFilter` uses tags |
| `gke` | `gcp/<project>/<location>/<name>` | `container.clusters.list`, or `container.clusters.get` for listed `clusters`; `container.clusters.connect` for clusters with a DNS endpoint; for `scopes`, `cloudasset.assets.searchAllResources` and the Cloud Asset API enabled, plus `resourcemanager.projects.get` and the Cloud Resource Manager API if `accountFilter` uses names or tags. Without a list or `scopes`, only `resourcemanager.projects.get` and the Cloud Resource Manager API |
| `aks` | `<cloud>/<subscription>/<resource group>/<name>` (`azure/...`, `azure-china/...`, `azure-government/...`) | Read access to the clusters and the "Azure Kubernetes Service Cluster User" role |

- **AWS regions:** without `regions`, icekube searches all regions that are enabled in each account and that `regionFilter` selects. Exclude regions that a service control policy blocks or that have no EKS, as they would count as failed. Roles are assumed in the region of the pod (`AWS_REGION`, or else `us-east-1`); in AWS GovCloud or China, set `AWS_REGION` or list `regions`.
- icekube logs in to each cluster with the identity that found it (see [Authentication](#authentication)), which also needs permission to `list` and `watch` the configured resources there.
- **Failures stay local.** Temporary errors are retried. If an account, region, project, subscription or single cluster still cannot be read, everything else is updated, and the clusters known from before are kept for the part that failed. A cluster is only dropped if a successful search no longer finds it. The job is then marked as failed and logs each `search failed` with its `scope`, so that you can alert on failed jobs. Exclude accounts that are not supposed to work with `accountFilter`.
- **Google Cloud without the Cloud Asset API:** an entry without `scopes`, `projects` and `clusters` asks the Cloud Resource Manager API for all projects that the identity can see, and lists the clusters of each. Projects where the GKE API is disabled count as having none. This takes a request per project instead of one per 500 clusters, so with thousands of projects, narrow it down with `accountFilter`, e.g. `"folders/123456789" in account.paths && !account.id.startsWith("sys-")` (the latter are Apps Script projects). The identity needs `container.clusters.list` in every selected project that uses GKE.
- **GKE endpoints:** icekube connects to the [DNS-based endpoint](https://cloud.google.com/kubernetes-engine/docs/concepts/network-isolation) of a cluster if that allows external traffic, and else to its IP address. The former is served by Google, so icekube needs no network connection to private clusters, but it also requires the permission `container.clusters.connect`, which e.g. `roles/container.clusterViewer` has. Without it, every request is denied, even if Kubernetes RBAC allows it. Set `endpoint: dns` or `endpoint: ip` for a source to use only that one; a cluster without it then counts as failed. The choice follows the settings of the cluster, never whether a connection works, and a change restarts its streams.
- A source returning zero clusters counts as failed even if individual searches also failed, unless it sets `allowEmpty: true`. A filter evaluation error preserves the previously selected entry. Azure and the project search of Google Cloud hide what an identity may not read instead of failing, so list `subscriptions` or `projects` to keep the clusters of one when access to it is lost.
- **Clusters that are being created or deleted** are not added, and do not count as failed. A known cluster stays in the kubeconfig until it is really gone, as deleting one can take long or fail. Until then, icekube logs errors once its API server stops responding.
- A cluster that is missing from the kubeconfig for longer than `removalGrace` counts as removed, and all of its objects are marked as deleted. Until then it is streamed as before. If icekube restarts in the meantime, the cluster is no longer streamed, and is only cleaned up once `staleTTL` has passed (never if that is `0s`).
- [Filters](#selecting-clusters) select which accounts are searched and which clusters are written. A ConfigMap holds up to 1 MiB, enough for roughly 400 to 500 clusters, or fewer if they have many tags.
- AKS clusters without Microsoft Entra ID authentication are skipped with a warning, unless the source sets [`localAccounts: true`](#aks-clusters-without-microsoft-entra-id).

Each cluster in the kubeconfig carries metadata from the cloud API as the extension `client.authentication.k8s.io/exec`:

```json
{
  "provider": "eks",
  "id": "arn:aws:eks:us-east-1:222222222222:cluster/prod",
  "account": "222222222222",
  "location": "us-east-1",
  "name": "prod",
  "createdAt": "2024-01-02T03:04:05Z",
  "tags": {"team": "platform"}
}
```

`id` is the ARN, the path of the GKE cluster or the Azure resource ID; `account` the account, project or subscription; and `tags` the tags or GKE resource labels. AKS clusters also have a `resourceGroup`. All of it is recorded in `icekube_clusters`, so do not keep secrets in tags. When it changes, icekube adds a row without interrupting the streams:

```sql
-- Trino: clusters by team
SELECT _icekube_cluster, json_extract_scalar(
         namedCluster.cluster.extensions['client.authentication.k8s.io/exec'], '$.tags.team') AS team
FROM (SELECT *, row_number() OVER (PARTITION BY _icekube_cluster ORDER BY _icekube_ts DESC) AS rn FROM k8s.icekube_clusters)
WHERE rn = 1;
```

The streaming pods restart until the first run has found clusters. Start it right after installing with:

```bash
kubectl create job --from=cronjob/icekube-discover icekube-discover-now
```

To see what it finds, run `icekube discover -config config.yaml -output -`, with a config that has the `discovery` section above (without `enabled`) and `resources`.

### AKS clusters without Microsoft Entra ID

These clusters do not accept Azure identities, only the client certificate of their local account. To include them, opt in per source:

```yaml
discovery:
  aks:
    - tenantID: 00000000-0000-0000-0000-000000000001
      localAccounts: true # default: false
```

- **This gives icekube full access to those clusters.** On a cluster without Microsoft Entra ID, the user certificate has the same rights as the admin one, and Kubernetes RBAC cannot limit it to `list` and `watch`. A leaked certificate can only be revoked by rotating the certificates of the whole cluster (`az aks rotate-certs`). Prefer enabling Microsoft Entra ID where you can.
- The identity needs no other role than "Azure Kubernetes Service Cluster User", which discovery uses anyway.
- The certificate is not written to the kubeconfig. The streaming pods get it from Azure when they connect and keep it in memory, so they also need to reach `management.azure.com`. They get it again before it expires and when the cluster rejects it. After `az aks rotate-certs`, the next run of the discovery job also updates the CA.
- Clusters with Microsoft Entra ID always use tokens, never a certificate, even if access is denied. Clusters with neither Microsoft Entra ID nor local accounts are skipped.

EKS and GKE need no such option, as all of their clusters accept identities of their cloud.

### Using your own job

Any other job can write the kubeconfig instead, to the Secret or ConfigMap set in `kubeconfig`. Changes are picked up within about a minute, without a restart, and only affect the clusters whose entries changed. Such a job should keep the previous entries of whatever it could not read, use stable and unique context names, and not write short-lived tokens, since every change restarts the streams of that cluster. Restrict write access to it: a kubeconfig can make icekube run commands with its own cloud permissions.

---

## Authentication

Without a kubeconfig, icekube streams only the cluster it runs in, with the ServiceAccount of its pod. Every other cluster needs a login in its kubeconfig. `icekube token` provides that for EKS, GKE and AKS, and `icekube discover` uses it.

### Cloud credentials

For each cloud, icekube uses the first of these that exists. The choice is logged at startup, and also applies to the Iceberg catalog and storage (for AWS, see [below](#iceberg-catalog-and-storage)):

| | AWS | Google Cloud | Azure |
|---|---|---|---|
| 1. What the cloud set up for the pod | EKS Pod Identity, IRSA, `AWS_*` variables | GKE Workload Identity, `GOOGLE_APPLICATION_CREDENTIALS` | AKS Workload Identity, client secret or certificate in `AZURE_*` variables |
| 2. Token issued by Kubernetes | `AssumeRoleWithWebIdentity` | Workload Identity Federation | Federated credential |
| 3. SDK default | Role of the node | Service account of the node | Managed identity of the node |

Static AWS keys for the storage of the catalog, such as `AWS_ACCESS_KEY_ID` in `envFrom`, count as the first and are then used for EKS too. Set them as catalog properties instead if EKS needs another identity.

The chart mounts tokens for the ServiceAccount, each valid for one cloud only, and `cloudAuth` says who to become with them:

```yaml
cloudAuth:
  aws:
    roleARN: arn:aws:iam::111111111111:role/icekube # optional, see below
  gcp:
    workloadIdentityProvider: projects/123456789/locations/global/workloadIdentityPools/icekube/providers/cluster
    serviceAccount: icekube@example.iam.gserviceaccount.com # optional
  azure:
    clientID: 00000000-0000-0000-0000-000000000001
    tenantID: 00000000-0000-0000-0000-000000000002
```

Each cloud has to trust the OIDC issuer of the cluster that icekube runs in (`kubectl get --raw /.well-known/openid-configuration`), which it must be able to reach, or whose keys you upload where the cloud supports that:

| | Trust to set up | Subject | Audience |
|---|---|---|---|
| AWS | IAM OIDC provider, and a role that allows `sts:AssumeRoleWithWebIdentity` | `system:serviceaccount:<namespace>:<name>` | `sts.amazonaws.com` |
| Google Cloud | Workload identity pool with an OIDC provider | `system:serviceaccount:<namespace>:<name>` | The default of the provider |
| Azure | Federated credential on an application or user-assigned identity | `system:serviceaccount:<namespace>:<name>` | `api://AzureADTokenExchange` |

Always restrict the subject. Otherwise, every ServiceAccount of the cluster can use the role.

#### Logging in to EKS clusters

icekube logs in to a cluster with the roles that found it. Each `discovery.eks` entry can name another identity for that, which needs an [access entry](https://docs.aws.amazon.com/eks/latest/userguide/access-entries.html) in the clusters:

```yaml
eks:
  - roleARN: arn:aws:iam::111111111111:role/icekube-discover
    accountRole: icekube-discover
    loginRoleARN: arn:aws:iam::111111111111:role/icekube # one role for all clusters
  - roleARN: arn:aws-cn:iam::222222222222:role/icekube-discover
    accountRole: icekube-discover
    loginRole: icekube # or a role in the account of each cluster
```

`loginRoleARN` is assumed by the identity of the pod, and `loginRole` from `roleARN` like `accountRole`.

The identity of the pod is preferred, but cannot assume roles of another AWS partition. For those, such as the China entry above with `cloudAuth.aws.roleARN` in the commercial partition, icekube assumes the first role directly with the token of Kubernetes. That role has to trust the OIDC issuer, `externalID` cannot be used, and the chart needs `cloudAuth.enabled`.

For several organizations:

- **AWS**: without `cloudAuth.aws.roleARN`, the `roleARN` of each source is assumed directly with the token, so each organization trusts the OIDC issuer. With it, or with a native identity, that role assumes the others, so each organization trusts the role. `externalID` only works with the latter.
- **Google Cloud**: grant each organization's roles to the same identity, or use `impersonateServiceAccount`.
- **Azure**: use one multi-tenant application, or set `clientID` for each source. A client secret or certificate in `AZURE_*` variables only works for its own tenant, so other tenants need a `clientID`.

#### Azure China and Government

Set `cloud` to `china` or `government` on the `discovery.aks` entries of those clouds:

```yaml
aks:
  - tenantID: 00000000-0000-0000-0000-000000000004
    cloud: china
    clientID: 00000000-0000-0000-0000-000000000005
```

The clouds share no identities, so unless the pod's own identity is in that cloud (according to `AZURE_AUTHORITY_HOST`), the entry needs a `clientID` of an application registered there. Its federated credential trusts the cluster that icekube runs in, with the audience `api://AzureADTokenExchangeChina` or `api://AzureADTokenExchangeUSGov`. The chart mounts those tokens with `cloudAuth.enabled`.

This is about finding and logging in to clusters. The catalog and storage use one identity; if that is in one of these clouds but not set up by AKS, set `AZURE_AUTHORITY_HOST` with `env`.

#### Iceberg catalog and storage

The catalog and storage use the same credentials, also in another cloud than the one icekube runs in. With tokens issued by Kubernetes, that takes:

| Storage | Chart values |
|---|---|
| S3 | `cloudAuth.aws.roleARN`, and the region of the bucket as `s3.region` |
| Cloud Storage | `cloudAuth.gcp.workloadIdentityProvider` |
| Azure Data Lake Storage | `cloudAuth.azure.clientID` and `tenantID` |

**`cloudAuth.aws.roleARN` is required for S3 and SigV4.** Without it, the token is only used to assume the roles of `discovery` sources and clusters, and the catalog and storage fall back to the default credentials of the AWS SDK. For example, to write to S3 from GKE or AKS:

```yaml
cloudAuth:
  aws:
    roleARN: arn:aws:iam::111111111111:role/icekube
config:
  catalog:
    properties:
      s3.region: us-east-1
```

REST catalogs that expect AWS Signature Version 4, such as AWS Glue and S3 Tables, need these catalog properties:

```yaml
type: rest
uri: https://glue.us-east-1.amazonaws.com/iceberg # S3 Tables: https://s3tables.us-east-1.amazonaws.com/iceberg
warehouse: "111111111111" # S3 Tables: the ARN of the table bucket
rest.sigv4-enabled: "true"
rest.signing-name: glue # S3 Tables: s3tables
rest.signing-region: us-east-1
```

Requests are signed with `s3.access-key-id` and `s3.secret-access-key` if the catalog properties have them, and else with the credentials above.

For other REST catalogs, set the `token` or `credential` property. icekube does not exchange its Kubernetes token for either.

### Logins in a kubeconfig

The image does not contain the exec plugins of the cloud providers. Use `icekube token` instead:

```yaml
users:
  - name: my-cluster
    user:
      exec:
        apiVersion: client.authentication.k8s.io/v1
        interactiveMode: Never
        command: icekube
        args: [token, eks, --cluster, my-cluster, --region, us-east-1] # optional: --role-arn (repeatable), --external-id
        # args: [token, gke] # optional: --impersonate-service-account
        # args: [token, aks] # optional: --tenant-id, --client-id, --server-id
        # args: [token, aks, --local-account, --resource-id, /subscriptions/...] # without Microsoft Entra ID
```

With `provideClusterInfo: true`, `--cluster`, `--region`, `--server-id` and `--resource-id` default to the metadata in the extension described above, so clusters with the same identity can share a user.

icekube recognizes this command and gets the token or certificate itself instead of starting a process, unless `env` is set. The same kubeconfig works with `kubectl` if `icekube` is installed. The identity needs permission to `list` and `watch` the configured resources in each cluster.

Other exec plugins can be copied into a shared volume by `initContainers`.
