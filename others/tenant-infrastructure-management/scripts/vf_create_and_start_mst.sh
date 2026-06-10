#!/bin/bash

export KUBECONFIG=/etc/kubernetes/admin.conf
while true
do
   kubectl get node `hostname`
   if [ $? -eq 0 ]; then
       break
   fi
   sleep 10
   echo "Waiting for kube-apiserver to be ready."
done
NIC1=`bash -c "kubectl get node \`hostname\` -o yaml | yq .metadata.labels | grep node.cluster.x-k8s.io/appdata-interface-name | cut -d ' ' -f 2"`
NIC2=`ip link show $NIC1 | head -1 | cut -d ' ' -f 2 | cut -d : -f 1`
bash -c "echo `cat /sys/class/net/$NIC2/device/sriov_totalvfs` > /sys/class/net/$NIC2/device/sriov_numvfs"
mst start
modprobe mst_pci
