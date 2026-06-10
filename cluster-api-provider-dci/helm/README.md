Helm chart for the Cluster API Provider DCI Controller
===========================

## Overview
This document describes how to create, install and uninstall a helm chart for the Cluster API Provider DCI Controller.

## Prerequisites
- kubebuilder v4.4.0+
- helm v3.17.0+

## Create a helm chart

You can create a helm chart by running
```
make helmchart
```
under the directory containing the `Makefile`.
The helm chart will be created under the `dist` directory with the name `cluster-api-provider-dci-<version>.tgz`.

**If the make command fails (especially due to patch errors):**

- Check the error message output to the console.
- If you see errors related to patch application (e.g., `.orig` or `.rej` files are generated), it usually means the patch file is outdated or does not match the latest base file.
- In this case, update the patch file to match the latest version of the base file. Re-create the patch by comparing the intended changes against the current base file, and generate a new patch file.
- After updating the patch file, try running `make helmchart` again.

## Install

The image repository of Cluster API Provider DCI Controller must be accessible from the Workload cluster.
You can install Cluster API Provider DCI Controller by running the following command.

```
helm install cluster-api-provider-dci-controller dist/cluster-api-provider-dci-<version>.tgz \ # Path to helm chart
    --create-namespace \
    --namespace cluster-api-provider-dci-system \ # Namespace for the controller
    --set controllerManager.container.image.repository=cluster-api-provider-dci-controller \ # image repository
    --set controllerManager.container.image.tag=v1.0.0 \                # image tag
    --set-file managementKubeconfig=/path/to/management.kubeconfig      # path to kubeconfig to access the Management Cluster
```

If you see the following message, the operation was successful.

```
NAME: cluster-api-provider-dci-1-1748568744 # NAME is used for uninstallation.
LAST DEPLOYED: Fri May 30 01:32:24 2025
NAMESPACE: cluster-api-provider-dci-system
STATUS: deployed
REVISION: 1
TEST SUITE: None
```

## Uninstall

You can uninstall Cluster API Provider DCI Controller by running

```
$ helm uninstall cluster-api-provider-dci-controller -n cluster-api-provider-dci-system
These resources were kept due to the resource policy:
[CustomResourceDefinition] dciclusters.infrastructure.cluster.x-k8s.io
[CustomResourceDefinition] dcimachines.infrastructure.cluster.x-k8s.io
[CustomResourceDefinition] dcimachinetemplates.infrastructure.cluster.x-k8s.io

release "cluster-api-provider-dci-controller" uninstalled
```

If you want to delete the Namespace or CustomResourceDefinition, delete it manually.

```
$ kubectl delete namespace cluster-api-provider-dci-system
namespace "cluster-api-provider-dci-system" deleted
$ kubectl delete crd dciclusters.infrastructure.cluster.x-k8s.io
customresourcedefinition.apiextensions.k8s.io "dciclusters.infrastructure.cluster.x-k8s.io" deleted
$ kubectl delete crd dcimachines.infrastructure.cluster.x-k8s.io
customresourcedefinition.apiextensions.k8s.io "dcimachines.infrastructure.cluster.x-k8s.io" deleted
$ kubectl delete crd dcimachinetemplates.infrastructure.cluster.x-k8s.io
customresourcedefinition.apiextensions.k8s.io "dcimachinetemplates.infrastructure.cluster.x-k8s.io" deleted
```
