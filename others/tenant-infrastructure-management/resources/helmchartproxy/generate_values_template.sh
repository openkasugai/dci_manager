#!/bin/bash

REPO=https://helm.ngc.nvidia.com/nvidia
CHART=gpu-operator
VERSION=v25.3.0
VALUES_MINE=gpu-operator-values.yaml

helm repo add tmp $REPO > /dev/null 2>&1
helm pull tmp/$CHART --version=$VERSION > /dev/null 2>&1
tar xzvf $CHART-$VERSION.tgz > /dev/null 2>&1
rm -rf $CHART-$VERSION.tgz
helm repo remove tmp > /dev/null 2>&1

VALUES_ORIG=$CHART/values.yaml

yq eval '.. | select((tag == "!!map" or tag == "!!seq") | not) | (path | join(".")) + "=" + .' ${VALUES_ORIG} > ${VALUES_ORIG}.properties
yq eval '.. | select((tag == "!!map" or tag == "!!seq") | not) | (path | join(".")) + "=" + .' ${VALUES_MINE} > ${VALUES_MINE}.properties
diff -uw ${VALUES_ORIG}.properties ${VALUES_MINE}.properties | grep -e "^+[a-z]" | sed s/"^+"//g > tmp1
yq -p=props -oy tmp1 > tmp2
echo "  valuesTemplate: |"
cat tmp2 | sed s/^/"    "/g
rm -rf ${CHART} ${VALUES_ORIG}.properties ${VALUES_MINE}.properties tmp1 tmp2
