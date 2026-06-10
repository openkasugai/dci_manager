#!/bin/sh

while true
do
    if [ `kubectl get pods -n loki | grep -v STATUS | grep -v Running | wc -l` -eq 0 ]; then
        echo "Loki is ready. Start installation of Prometheus."
        break
    else
        sleep 10
    fi
done

wget https://github.com/mikefarah/yq/releases/latest/download/yq_linux_amd64 -O /usr/local/bin/yq
chmod +x /usr/local/bin/yq
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm pull prometheus-community/kube-prometheus-stack --version 81.2.0
tar xzvf kube-prometheus-stack*.tgz -C /tmp
K8S_CONTROL_PLANE_NODE_NAME=`kubectl get nodes | grep control-plane | sed -e 's/  */ /g' | cut -d ' ' -f 1 | sort | head -1`
sed -i s/K8S_CONTROL_PLANE_NODE_NAME/${K8S_CONTROL_PLANE_NODE_NAME}/g ../resources/prometheus/patch.yaml
yq -i eval-all '. as $item ireduce ({}; . * $item)' /tmp/kube-prometheus-stack/values.yaml ../resources/prometheus/patch.yaml
helm install prometheus prometheus-community/kube-prometheus-stack --version 81.2.0 -n prometheus -f /tmp/kube-prometheus-stack/values.yaml
cat /tmp/kube-prometheus-stack/values.yaml
