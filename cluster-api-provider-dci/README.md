# cluster-api-provider-dci
cluster-api-provider-dci is a Cluster API infrastructure provider for DCI environments. It reconciles infrastructure CRDs for clusters and machines, and integrates with resource-pool-manager resources to provision and manage DCI-backed infrastructure declaratively.

## Description
cluster-api-provider-dci manages infrastructure lifecycle resources such as `DCICluster`, `DCIMachine`, and `DCIMachineTemplate` for Cluster API. It bridges Cluster API objects with DCI-specific infrastructure by coordinating Kubernetes custom resources and related external infrastructure operations. The project is intended to run on Kubernetes and is configured through Helm values to match each environment, including controller image settings and runtime configuration.

## Getting Started

### Prerequisites
- go version v1.26.2+
- buildah
- helm version v3+
- kubectl version v1.34.2+.
- Access to a Kubernetes v1.34.2+ cluster.

### To Deploy on the cluster

#### Build the container image by using buildah

```sh
make buildah-build IMG=localhost/cluster-api-provider-dci:1.0.0
```

**NOTE:** This target internally runs `sudo buildah bud`. Use an image name and tag that can be pulled from your target cluster.

#### Update the Helm chart values for your environment

Edit `dist/chart/values.yaml` and adjust at least the following settings:

- `controllerManager.container.image.repository`
- `controllerManager.container.image.tag`

```sh
vi dist/chart/values.yaml
```

#### Install or upgrade the chart

```sh
helm upgrade --install cluster-api-provider-dci -n cluster-api-provider-dci-system --create-namespace ./dist/chart
```

> **NOTE**: If you encounter RBAC errors, you may need to grant yourself cluster-admin
privileges or be logged in as admin.

### To Uninstall

Uninstall the Helm release.

```sh
helm uninstall cluster-api-provider-dci -n cluster-api-provider-dci-system
```

## Project Distribution

Following the options to release and provide this solution to the users.

### By providing a bundle with all YAML files

1. Build the installer for the image built and published in the registry:

```sh
make build-installer IMG=<some-registry>/cluster-api-provider-dci:tag
```

**NOTE:** The makefile target mentioned above generates an 'install.yaml'
file in the dist directory. This file contains all the resources built
with Kustomize, which are necessary to install this project without its
dependencies.

2. Using the installer

Users can just run 'kubectl apply -f <URL for YAML BUNDLE>' to install
the project, i.e.:

```sh
kubectl apply -f https://raw.githubusercontent.com/<org>/cluster-api-provider-dci/<tag or branch>/dist/install.yaml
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

