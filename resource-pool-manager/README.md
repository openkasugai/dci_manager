# resource-pool-manager
resource-pool-manager is a Kubernetes controller for managing tenant-facing infrastructure resources in a DCI environment. It provides CRDs and reconciliation logic for logical servers, tenant logical networks, and alert-driven operational workflows, and is distributed primarily as a Helm chart.

## Description
resource-pool-manager manages the lifecycle of infrastructure-related custom resources such as `LogicalServer`, `TenantLogicalInfra`, `DeviceAlert`, and `MachineAlert`. It coordinates Kubernetes resources with external infrastructure services and configuration data so that tenant logical infrastructure, server allocation requirements, and alert handling can be managed declaratively from the cluster. The project is intended to be deployed into Kubernetes and configured through Helm values to match the target environment, including database endpoints, external service endpoints, and optional gRPC mTLS settings.

## Getting Started

### Prerequisites
- go version v1.26.2+
- buildah
- helm version v3+
- kubectl version v1.36.3+.
- Access to a Kubernetes v1.36.3+ cluster.

### To Deploy on the cluster

#### Build the container images by using buildah

```sh
make buildah-build \
    IMG=localhost/resource-pool-manager:1.0.0 \
    ALERT_RECEIVER_IMG=localhost/rpm-alert-receiver:1.0.0
```

**NOTE:** This command internally runs `buildah bud`. Use image names and tags that are reachable from the target cluster.

#### Update the Helm chart values for your environment

Edit `dist/chart/values.yaml` and adjust at least the following settings:

- `controllerManager.container.image.repository`
- `controllerManager.container.image.tag`
- `alertReceiver.container.image.repository`
- `alertReceiver.container.image.tag`
- `config.configYaml`

If you enable gRPC mTLS, see [grpc-client-tls-setup-memo.md](./grpc-client-tls-setup-memo.md) for the required cert-manager and shared CA settings.

```sh
vi dist/chart/values.yaml
```

#### Install or upgrade the chart

```sh
helm upgrade --install resource-pool-manager -n resource-pool-manager-system --create-namespace ./dist/chart
```

> **NOTE**: If you encounter RBAC errors, you may need to grant yourself cluster-admin
privileges or be logged in as admin.

### To Uninstall

Uninstall the Helm release.

```sh
helm uninstall resource-pool-manager -n resource-pool-manager-system
```

## Project Distribution

Following the options to release and provide this solution to the users.

### By providing a bundle with all YAML files

1. Build the installer for the image built and published in the registry:

```sh
make build-installer IMG=<some-registry>/resource-pool-manager:tag
```

**NOTE:** The makefile target mentioned above generates an 'install.yaml'
file in the dist directory. This file contains all the resources built
with Kustomize, which are necessary to install this project without its
dependencies.

2. Using the installer

Users can just run 'kubectl apply -f <URL for YAML BUNDLE>' to install
the project, i.e.:

```sh
kubectl apply -f https://raw.githubusercontent.com/<org>/resource-pool-manager/<tag or branch>/dist/install.yaml
```

### By providing a Helm Chart

1. Generate Helm chart artifacts using the standard project workflow.

```sh
make helmchart \
    IMG=<some-registry>/resource-pool-manager:tag \
    ALERT_RECEIVER_IMG=<some-registry>/rpm-alert-receiver:tag
```

2. Confirm the generated artifacts.

- `dist/chart/*` (chart sources)
- `dist/resource-pool-manager-<version>.tgz` (packaged chart)

**NOTE:** Helm Plugin v2-alpha generates chart sources from `dist/install.yaml`.
In this repository, `make helmchart` is the recommended command because it runs the full workflow:

- `make build-installer` to regenerate `dist/install.yaml`
- manifest split for alert-receiver (`dist/install-controller-manager.yaml`, `dist/install-alert-receiver.yaml`)
- `kubebuilder edit --plugins=helm/v2-alpha --manifests=dist/install-controller-manager.yaml`
- yq-based generation of `dist/chart/templates/alert-receiver/resources.yaml`
- copy overrides from `helm/patches/chart/*` and package the chart

Update `config/default/*` first when changing manifests, then run
`make helmchart` to regenerate `dist/install.yaml`, `dist/chart/*`, and `dist/*.tgz`.
When manifests change, also verify chart overrides under `helm/patches/chart` remain consistent with the regenerated chart.
`kubebuilder` is resolved from PATH by default.
Override with `KUBEBUILDER_BIN` when a specific binary is required.

If you run `kubebuilder edit` directly for troubleshooting,
`--force` regenerates preserved files except `Chart.yaml`.

## Contributing
// TODO(user): Add detailed information on how you would like others to contribute to this project

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)
