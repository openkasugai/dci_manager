# resource-pool-manager
resource-pool-manager is a Kubernetes controller for managing tenant-facing infrastructure resources in a DCI environment. It provides CRDs and reconciliation logic for logical servers, tenant logical networks, and alert-driven operational workflows, and is distributed primarily as a Helm chart.

## Description
resource-pool-manager manages the lifecycle of infrastructure-related custom resources such as `LogicalServer`, `TenantLogicalInfra`, `DeviceAlert`, and `MachineAlert`. It coordinates Kubernetes resources with external infrastructure services and configuration data so that tenant logical infrastructure, server allocation requirements, and alert handling can be managed declaratively from the cluster. The project is intended to be deployed into Kubernetes and configured through Helm values to match the target environment, including database endpoints, external service endpoints, and optional gRPC mTLS settings.

## Getting Started

### Prerequisites
- go version v1.26.2+
- buildah
- helm version v3+
- kubectl version v1.34.2+.
- Access to a Kubernetes v1.34.2+ cluster.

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

1. Build the chart using the optional helm plugin

```sh
kubebuilder edit --plugins=helm/v1-alpha
```

2. See that a chart was generated under 'dist/chart', and users
can obtain this solution from there.

**NOTE:** If you change the project, you need to update the Helm Chart
using the same command above to sync the latest changes. Furthermore,
if you create webhooks, you need to use the above command with
the '--force' flag and manually ensure that any custom configuration
previously added to 'dist/chart/values.yaml' or 'dist/chart/manager/manager.yaml'
is manually re-applied afterwards.

## Contributing
// TODO(user): Add detailed information on how you would like others to contribute to this project

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)

## License

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

