#!/bin/sh

# Get Worker Node Num
WORKER_COUNT=$(kubectl get nodes --no-headers \
  | grep -v control-plane \
  | grep -v master \
  | wc -l)

echo "Worker nodes: $WORKER_COUNT"

while true
do
    # Get "Completed" nvidia CUDA validator Pod Num
    COMPLETED_COUNT=$(kubectl get pods -n gpu-operator --no-headers \
      | grep nvidia-cuda-validator \
      | awk '$3=="Completed"' \
      | wc -l)

    if [ "$WORKER_COUNT" -eq "$COMPLETED_COUNT" ]; then
        echo "GPU Operator is ready. Start installation of DRA driver."
        break
    else
        sleep 10
    fi
done

# Install k8s-dra-driver-gpu
WORK_DIR=$PWD
cd /root
helm repo add nvidia https://helm.ngc.nvidia.com/nvidia && helm repo update
helm install nvidia-dra-driver-gpu nvidia/nvidia-dra-driver-gpu \
    --version="25.8.0" \
    --create-namespace \
    --namespace nvidia-dra-driver-gpu \
    --set nvidiaDriverRoot=/run/nvidia/driver \
    --set gpuResourcesEnabledOverride=true
