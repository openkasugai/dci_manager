# cluster-api-provider-dci
cluster-api-provider-dci is a Cluster API infrastructure provider for DCI environments. It reconciles infrastructure CRDs for clusters and machines, and integrates with resource-pool-manager resources to provision and manage DCI-backed infrastructure declaratively.

## Description
cluster-api-provider-dci manages infrastructure lifecycle resources such as `DCICluster`, `DCIMachine`, and `DCIMachineTemplate` for Cluster API. It bridges Cluster API objects with DCI-specific infrastructure by coordinating Kubernetes custom resources and related external infrastructure operations. The project is intended to run on Kubernetes and is configured through Helm values to match each environment, including controller image settings and runtime configuration.

## Getting Started

### Prerequisites
- go version v1.26.2+
- buildah
- kubectl version v1.36.3+.
- Access to a Kubernetes v1.36.3+ cluster.

### To Deploy on the cluster

#### Build the container image by using buildah

```sh
make buildah-build IMG=localhost/cluster-api-provider-dci:1.0.0
```

**NOTE:** This target internally runs `sudo buildah bud`. Use an image name and tag that can be pulled from your target cluster.

#### Prepare local cluster-api-provider installation

This component is expected to be deployed via the `clusterctl init` command.

First, run the following command to build the installer YAML file and the local repository so that `clusterctl init` can read the required information from the local filesystem.
`CAPDCI_VERSION` must match the version in `metadata.yaml` and include major and minor version (e.g., `<major>.<minor>.<patch>` or `v<major>.<minor>.<patch>`).

```sh
make build-local-repository IMG=localhost/cluster-api-provider-dci:1.0.0 CAPDCI_VERSION=v1.0.0
```

Create a file at `$HOME/.cluster-api/clusterctl.yaml` with the following content to support local repository for clusterctl command.
- Adjust the `{base_path}` in `url` for your environment. Typically, set the path up to `dci_manager/cluster-api-provider-dci/dist`.
- Uncomment and adjust the `repository` and `tag` as appropriate for your environment if you need.

```yaml
providers:
  - name: "capdci"
    url: "{base_path}/infrastructure-capdci/latest/infrastructure-components.yaml"
    type: "InfrastructureProvider"

# Uncomment below fields if you want to override Image without changing installer YAML file.
# images:
#   infrastructure-capdci:
#     repository: localhost
#     name: cluster-api-provider-dci
#     tag: dev
```

#### Install with cluster-api

```sh
clusterctl init --infrastructure capdci:v1.0.0
```

Need to restart cluster-api-provider-dci after deploying CRDs for resource-pool-manager.

```sh
kubectl rollout restart deployment -n capdci-system
```

### To uninstall with cluster-api

Uninstall 

```sh
clusterctl delete --all
```


## Contributing
// TODO(user): Add detailed information on how you would like others to contribute to this project

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)
