#!/bin/bash

TENANT_NAMESPACE="$1"

CLUSTERRESOURCESETS=`kubectl get clusterresourceset -n ${TENANT_NAMESPACE}| grep -v NAME | sed -e 's/  */ /g' | cut -d ' ' -f 1`
for CLUSTERRESOURCESET in ${CLUSTERRESOURCESETS}
do
    CONFIGMAPS=`kubectl get clusterresourceset ${CLUSTERRESOURCESET} -n ${TENANT_NAMESPACE} -o yaml | yq .spec.resources[].name`
    for CONFIGMAP in $CONFIGMAPS
    do
	echo $CONFIGMAP
	kubectl delete configmap $CONFIGMAP -n ${TENANT_NAMESPACE}
    done
kubectl delete clusterresourceset ${CLUSTERRESOURCESET} -n ${TENANT_NAMESPACE}
done

HELM_CHART_PROXIES=`kubectl get helmchartproxies -n ${TENANT_NAMESPACE} | grep -v NAME | sed -e 's/ \+/ /g' | cut -d ' ' -f 1`
for HELM_CHART_PROXY in ${HELM_CHART_PROXIES}
do
    kubectl delete helmchartproxy $HELM_CHART_PROXY -n ${TENANT_NAMESPACE}
done

echo "Components successfully cleaned up."
