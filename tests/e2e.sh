#!/usr/bin/env bash
# From an empty kind cluster to a query in a real database.
# Needs docker, kind and kubectl, and a kind cluster as the current context.
set -euo pipefail
cd "$(dirname "$0")/.."
cnpg=1.31.0
trap '[[ $? == 0 ]] || { kubectl -n boutique get postgres,cluster,pods -o wide; kubectl -n boutique describe postgres; kubectl -n granit logs deploy/granit --tail 50; }' EXIT

docker build -t granit:dev .
kind load docker-image granit:dev --name "${KIND_CLUSTER:-kind}"
kubectl apply --server-side -f "https://github.com/cloudnative-pg/cloudnative-pg/releases/download/v$cnpg/cnpg-$cnpg.yaml"
kubectl -n cnpg-system rollout status deploy/cnpg-controller-manager --timeout 180s
kubectl apply -f contract/
kubectl wait --for condition=Established --timeout 60s crd postgreses.calada.cloud
kubectl apply -f deploy/granit.yaml
kubectl -n granit rollout status deploy/granit --timeout 120s

kubectl create namespace boutique
sed 's/cpu: "2"/cpu: 250m/; s/4Gi/512Mi/; s/50Gi/1Gi/' examples/postgres.yaml | kubectl apply -f -
kubectl -n boutique wait --for condition=Ready --timeout 300s postgres/boutique-db

host=$(kubectl -n boutique get postgres boutique-db -o 'jsonpath={.status.endpoint.host}')
password=$(kubectl -n boutique get secret boutique-db-app -o 'jsonpath={.data.password}' | base64 -d)
image=$(kubectl -n boutique get cluster boutique-db -o 'jsonpath={.spec.imageName}')
answer=$(kubectl -n boutique run client --rm -i --quiet --restart Never --image "$image" --env "PGPASSWORD=$password" -- \
  psql -h "$host" -U app -d app -Atc "select 'hello from ' || current_setting('server_version_num')::int / 10000")
[[ $answer == *"hello from 18"* ]] || { echo "FAIL query: $answer"; exit 1; }
echo "ok   a real database answers at $host"
