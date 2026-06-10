#!/bin/bash

NAMESPACE=gpu-operator
CM_NAME=cuda-validator-state
DRA_NAMESPACE=nvidia-dra-driver-gpu
DRA_DS=nvidia-dra-driver-gpu-kubelet-plugin

while true; do

  CURRENT=$(kubectl get pods -n $NAMESPACE -o json | jq -c '
    .items
    | map(
        select(.metadata.name | contains("cuda-validator"))
        | {
            owner: (
              .metadata.ownerReferences[]?
              | select(.controller == true)
              | .uid
            ),
            finishedAt: (
              [
                .status.containerStatuses[]?
                | select(.state.terminated != null)
                | .state.terminated.finishedAt
              ] | max // empty
            )
          }
      )
    | map(select(.owner != null and .finishedAt != null))
    | if length == 0 then empty
      else
        group_by(.owner)
        | map({
            key: .[0].owner,
            value: (map(.finishedAt) | max)
          })
        | from_entries
      end
  ')

  if [ -z "$CURRENT" ] || [ "$CURRENT" = "null" ] || [ "$CURRENT" = "{}" ]; then
    echo "skip: no valid finishedAt"
    sleep 30
    continue
  fi

  # Get ConfigMap (If not, initialize)
  CM=$(kubectl get cm $CM_NAME -n $NAMESPACE -o json 2>/dev/null | jq -r '.data.state // "{}"')

  if [ "$CM" == "" ]; then
    CM="{}"
  fi

  # check update
  if [ "$CURRENT" != "$CM" ]; then
    echo "cuda-validator finishedAt update"

    echo "$CURRENT"

    # ConfigMap update
    kubectl create configmap $CM_NAME \
      -n $NAMESPACE \
      --from-literal=state="$CURRENT" \
      -o yaml --dry-run=client | kubectl apply -f -

    # Restart DRA DaemonSet
    kubectl rollout restart daemonset -n $DRA_NAMESPACE $DRA_DS
  fi

  sleep 30
done
