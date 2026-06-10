#!/bin/sh
set -e  # stop when an error occured

# 1. Check arg
if [ $# -ne 4 ]; then
    echo "Usage: $0 <namespace> <tenant_name> <tenant_harbor_ip> <tag_tenant>"
    exit 1
fi

TENANT_NAMESPACE="$1"
TENANT_NAME="$2"
HARBOR_TNT="$3"
CUSTOM_IMAGE_TAG="$4"

# 2. Output directory
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
OUTPUT_DIR="${SCRIPT_DIR}/../deployments/${TENANT_NAMESPACE}-components"
mkdir -p "$OUTPUT_DIR"

# 3. Setting tenant namespace as environment
export TENANT_NAMESPACE
export TENANT_NAME
export CLUSTER_AUTOSCALER_MGMT_KUBECONFIG=$(kubectl get secret -n ${TENANT_NAMESPACE} cluster-autoscaler-mgmt-kubeconfig-for-${TENANT_NAME} -o jsonpath='{.data.kubeconfig}')
export HARBOR_TNT
export CUSTOM_IMAGE_TAG

# 4. Process templates in the directory sequentially
for f in ${SCRIPT_DIR}/../deployments/components/*.yaml; do
    # Replace TENANT_NAME_SPACE and output the YAML file
    envsubst '$TENANT_NAMESPACE $TENANT_NAME $CLUSTER_AUTOSCALER_MGMT_KUBECONFIG $HARBOR_TNT $CUSTOM_IMAGE_TAG' < "$f" > "$OUTPUT_DIR/$(basename "$f")"
done

echo "Templates rendered to $OUTPUT_DIR/"
