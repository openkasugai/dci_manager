#!/usr/bin/env bash

while true
do
    # 1. 事前準備
    # 1.1 既存のRDMA Shared Device Pluginのリソース設定を取得
    CONFIG_JSON=$(kubectl get nicclusterpolicies.mellanox.com nic-cluster-policy \
    -o jsonpath='{.spec.rdmaSharedDevicePlugin.config}' )
    
    #1.2 更新用のRDMAリソース設定を保持
    UPDATED_CONFIG="${CONFIG_JSON}"

    #1.3 SriovNetworkNodePolicyの文字列を初期化
    ALL_POLICIES=""
    
    # 1.4 mofedドライバのRunningになっているノードの一覧を取得
    NODES=`kubectl get pods -A -o wide | grep mofed | grep Running | grep 1/1 | sed -e 's/ \+/ /g' | cut -d ' ' -f 8`

    for NODE in $NODES
    do
        # 2. 各ノードに対し、SriovNetworkNodePolicyが定義されているか確認し、
        kubectl get sriovnetworknodepolicy -A -o jsonpath='{range .items[*]}{.spec.nodeSelector}{"\n"}{end}' | grep "${NODE}"
        if [ $? -eq 0 ] ; then
            echo "${NODE} is skipped."
            continue
        else
            # 3. まだSriovNetworkNodePolicyが定義されていなければ、定義する(=VFを作成する)
            # 3-1. ノード上のアプリデータ用のNICを取得
            NIC1=$(kubectl get node "${NODE}" -o jsonpath='{.metadata.labels.node\.cluster\.x-k8s\.io/appdata-interface-name}')
            if [ -z "${NIC1}" ] ; then
                echo "No Appdata Interface. ${NODE} is skipped."
                continue
            fi

            # 3-2. mofedのPodを取得
            POD=`kubectl get pods -A -o wide | grep mofed | grep Running | grep 1/1 | grep ${NODE}| sed -e 's/ \+/ /g' | cut -d ' ' -f 2`
            
            # 3-3. ip link上のインタフェース名を取得
            NIC2=`kubectl exec -i -n nvidia-network-operator ${POD} -c mofed-container -- ip link show ${NIC1} | head -1 | cut -d ' ' -f 2 | cut -d : -f 1`
            
            # 3-4. 当該NICのVendorIDを取得(冒頭の"0x"は削除)
            VENDOR=$(kubectl exec -i -n nvidia-network-operator ${POD} -c mofed-container -- cat /sys/class/net/${NIC2}/device/vendor | sed 's/^0x//')
            
            # 3-5. 当該NICの最大VF数を取得
            MAX_VF_NUM=16
            if kubectl exec -i -n nvidia-network-operator ${POD} -c mofed-container -- test -f /sys/class/net/${NIC2}/device/sriov_totalvfs ; then
                MAX_VF_NUM=`kubectl exec -i -n nvidia-network-operator ${POD} -c mofed-container -- cat /sys/class/net/${NIC2}/device/sriov_totalvfs`
            else
                echo "/sys/class/net/${NIC2}/device/sriov_totalvfs is not found.Setting default value(${MAX_VF_NUM})"
            fi

            echo "Node: ${NODE}, NIC:${NIC1}(${NIC2}), VendorID: ${VENDOR}, Max VF: ${MAX_VF_NUM}"

            # 3-6. SriovNetworkNodePolicyの定義を、未作成ノードの分だけ作成
            ALL_POLICIES+=$(cat <<EOF

apiVersion: sriovnetwork.openshift.io/v1
kind: SriovNetworkNodePolicy
metadata:
  name: nic-policy-${NODE}
  namespace: nvidia-network-operator
spec:
  deviceType: netdevice
  mtu: 1500
  nicSelector:
    vendor: "${VENDOR}"
    pfNames: ["${NIC2}"]
  nodeSelector:
    kubernetes.io/hostname: ${NODE}
    feature.node.kubernetes.io/pci-${VENDOR}.present: "true"
  numVfs: ${MAX_VF_NUM}
  priority: 90
  isRdma: true
  resourceName: sriov_rdma
---

EOF
            )

            #4. 新しいvendorIDが確認された場合は、RDMAリソース設定を更新する
            #4.1 既存の設定に取得したvendorIDが設定済みかチェック
            if echo "${UPDATED_CONFIG}" | jq -e --arg v "${VENDOR}" '.configList[0].selectors.vendors | index($v)' >/dev/null; then
                echo "Vendor ${VENDOR} is already present. Nothing to do."
            else
                echo "Vendor NOT found"
                #4.2 新しいvendorIDをリストに追加したJSONを作成
                UPDATED_CONFIG=$(echo "$UPDATED_CONFIG" \
                    | jq --arg v "${VENDOR}" '.configList[0].selectors.vendors += [$v]')
            fi
        fi
    done

    # 5. RDMAリソース設定の更新があれば、それを反映させる
    if ! diff <(echo "$CONFIG_JSON" | jq -S .) <(echo "$UPDATED_CONFIG" | jq -S .) >/dev/null; then
        echo "Config has changed -> patch required"

        # 5.1 JSON をエスケープして patch 用に整形
        PATCHED_CONFIG=$(printf '%s' "$UPDATED_CONFIG" | jq -Rs .)

        # 5.2 JSONを反映
        kubectl patch nicclusterpolicies.mellanox.com nic-cluster-policy --type='json' \
        -p="[
            {
                \"op\": \"replace\",
                \"path\": \"/spec/rdmaSharedDevicePlugin/config\",
                \"value\": $PATCHED_CONFIG
            }
        ]"
        
        # 5.3 RDMA Shared Device Pluginをリスタート
        kubectl rollout restart ds rdma-shared-dp-ds -n nvidia-network-operator
    else
        echo "No changes -> skip patch"
    fi

    #6. SriovNetworkNodePolicyの追記があれば、それを反映させる
    if [[ -n "${ALL_POLICIES}" ]]; then
        echo "New SriovNetworkNodePolicy is generated. Apply required"
        echo ${ALL_POLICIES}
        echo "${ALL_POLICIES}" | kubectl apply -f -
    else
        echo "No changes -> skip apply"
    fi

    sleep 60
done
