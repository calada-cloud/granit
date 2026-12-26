#!/usr/bin/env bash
# From the last granit that let CloudNativePG write the backups to this one, then to CloudNativePG 1.32.
# Needs docker, k3d and kubectl, and an empty k3d cluster named granit-upgrade, or $K3D_CLUSTER.
set -euo pipefail
cd "$(dirname "$0")/.."
old=b0bd179105fe2105d4c33b2c20f86bba97b69c2b
cnpg=1.31.0
barman=0.16.0
cert_manager=1.22.0
# 1.32 is not released: this is a build of its branch.
next=${CNPG_MANIFEST:-https://raw.githubusercontent.com/cloudnative-pg/artifacts/1eaa7d1b2d36ac585463b90c394c46b9de9da785/manifests/operator-manifest.yaml}
k3d=${K3D_CLUSTER:-granit-upgrade}
KUBECONFIG=$(k3d kubeconfig write "$k3d")
export KUBECONFIG
trap '[[ $? == 0 ]] || { kubectl -n boutique get postgres,cluster,backup,pods -o wide; kubectl -n boutique describe postgres; kubectl -n granit logs deploy/granit --tail 50; }' EXIT

docker build -q -t granit:dev .
k3d image import granit:dev --cluster "$k3d"
kubectl apply --server-side -f "https://github.com/cloudnative-pg/cloudnative-pg/releases/download/v$cnpg/cnpg-$cnpg.yaml"
kubectl apply --server-side -f "https://github.com/cert-manager/cert-manager/releases/download/v$cert_manager/cert-manager.yaml"
kubectl -n cnpg-system rollout status deploy/cnpg-controller-manager --timeout 180s
kubectl apply -f contract/
tries=0
until kubectl wait --for condition=Established --timeout 60s crd postgreses.calada.cloud deletedservices.calada.cloud; do
  ((++tries < 10))
  sleep 1
done
kubectl apply -f tests/storage.yaml
kubectl -n storage rollout status deploy/rustfs --timeout 120s
postgres=$(grep -o 'ghcr.io/cloudnative-pg/postgresql:18[^"]*' src/cluster.rs)
kubectl -n storage run tools --image "$postgres" --command -- sleep infinity
kubectl -n storage wait --for condition=Ready --timeout 180s pod/tools
s3() { # s3 <python using s3>
  kubectl -n storage exec tools -- python3 -c "import boto3; s3 = boto3.client('s3', endpoint_url='http://rustfs:9000', region_name='us-east-1', aws_access_key_id='platform-test', aws_secret_access_key='platform-test-secret'); $1"
}
s3 "s3.create_bucket(Bucket='backups')"
curl -sSfL "https://raw.githubusercontent.com/calada-cloud/granit/$old/deploy/granit.yaml" | sed "s|granit:dev|ghcr.io/calada-cloud/granit:$old|" | kubectl apply -f -
kubectl -n granit rollout status deploy/granit --timeout 120s

same() {
  [[ $3 == "$2" ]] || { echo "FAIL $1: expected '$2', got '$3'"; exit 1; }
  echo "ok   $1"
}
database() { # database <name> [<restoreFrom>]
  sed "s/name: boutique-db/name: $1/; s/cpu: \"2\"/cpu: 250m/; s/4Gi/512Mi/; s/50Gi/1Gi/; s/^spec:/&${2:+\\n  restoreFrom: { $2 \}}/" examples/postgres.yaml | kubectl apply -f -
}
ready() { kubectl -n boutique wait --for condition=Ready --timeout 300s "postgres/$1"; }
sql() { # sql <name> <sql>
  local answer
  for _ in {1..30}; do
    answer=$(kubectl -n boutique exec "$1-1" -c postgres -- psql -d app -Atc "$2" 2>&1) && break
    sleep 2
  done
  echo "$answer"
}
backup() { # backup <name> <method>
  kubectl create -f - <<<"{\"apiVersion\": \"postgresql.cnpg.io/v1\", \"kind\": \"Backup\", \"metadata\": {\"name\": \"$1\", \"namespace\": \"boutique\"}, \"spec\": {\"cluster\": {\"name\": \"boutique-db\"}, $2}}"
  kubectl -n boutique wait --for 'jsonpath={.status.phase}=completed' --timeout 300s "backup/$1"
}
plugin='"method": "plugin", "pluginConfiguration": {"name": "barman-cloud.cloudnative-pg.io"}'
condition() { kubectl -n boutique get postgres boutique-db -o "jsonpath={.status.conditions[?(@.type==\"$1\")].reason}"; }
pod() { kubectl -n boutique get pod boutique-db-1 -o 'jsonpath={.metadata.uid} {.status.containerStatuses[0].restartCount}'; }
settled() { # settled <name> : it runs with the plugin
  for _ in {1..150}; do
    [[ $(kubectl -n boutique get pod "$1-1" -o 'jsonpath={.spec.initContainers[?(@.name=="plugin-barman-cloud")].name} {.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null) == "plugin-barman-cloud True" ]] && return
    sleep 2
  done
  echo "FAIL $1 runs with the plugin"; exit 1
}

kubectl create namespace boutique
database boutique-db
database deleted-db
ready boutique-db
ready deleted-db
sql boutique-db "create table orders (id int); insert into orders values (1)" >/dev/null
sql deleted-db "create table orders (id int); insert into orders values (7)" >/dev/null
backup before '"method": "barmanObjectStore"'
before=$(kubectl -n boutique get backup before -o 'jsonpath={.status.stoppedAt}')
sql boutique-db "insert into orders values (2)" >/dev/null
kubectl -n boutique wait --for condition=BackedUp --timeout 300s postgres/deleted-db
kubectl -n boutique delete postgres deleted-db --timeout 30s
kubectl -n boutique wait --for condition=cnpg.io/hibernation --timeout 180s cluster/deleted-db
uid=$(kubectl -n boutique get cluster boutique-db -o 'jsonpath={.metadata.uid}')
running=$(pod)

kubectl apply -f deploy/granit.yaml
kubectl -n granit rollout status deploy/granit --timeout 120s
kubectl -n boutique wait --for 'jsonpath={.status.conditions[?(@.type=="BackedUp")].reason}=PluginNotInstalled' --timeout 60s postgres/boutique-db
backup without-plugin '"method": "barmanObjectStore"'
same "without the plugin, nothing changes and the backups go on" "$running" "$(pod)"

kubectl -n cert-manager rollout status deploy/cert-manager-webhook --timeout 180s
tries=0
until kubectl apply --server-side -f "https://github.com/cloudnative-pg/plugin-barman-cloud/releases/download/v$barman/manifest.yaml"; do
  ((++tries < 30))
  sleep 2
done
kubectl -n cnpg-system rollout status deploy/barman-cloud --timeout 180s
settled boutique-db
ready boutique-db
same "the same cluster runs with the plugin" "$uid " "$(kubectl -n boutique get cluster boutique-db -o 'jsonpath={.metadata.uid} {.spec.backup.barmanObjectStore}')"
same "with its rows" 2 "$(sql boutique-db "select count(*) from orders")"
backup after "$plugin"
echo "ok   the plugin makes a backup"

kubectl apply --server-side --force-conflicts -f "$next"
kubectl -n cnpg-system rollout status deploy/cnpg-controller-manager --timeout 180s
sleep 20
ready boutique-db
settled boutique-db
backup on-next "$plugin"
same "the database is backed up with the next CloudNativePG" Succeeded "$(condition BackedUp)"
database copy-before "name: boutique-db, at: \"$before\""
database copy-last "name: boutique-db"
kubectl -n boutique patch deletedservice postgres-deleted-db --type merge -p '{"spec":{"recover":true}}'
ready copy-before
ready copy-last
same "a backup from before the plugin is restored" 1 "$(sql copy-before "select count(*) from orders")"
same "and the last one too" 2 "$(sql copy-last "select count(*) from orders")"
kubectl -n boutique wait --for create --timeout 60s postgres/deleted-db
ready deleted-db
settled deleted-db
same "a database deleted before the upgrade is recovered" 7 "$(sql deleted-db "select id from orders")"
archived() { s3 "print(s3.list_objects_v2(Bucket='backups', Prefix='boutique/boutique-db-')['KeyCount'] > 0)"; }
same "its backups are in the bucket" True "$(archived)"
kubectl -n boutique patch postgres boutique-db --type merge -p '{"spec":{"deletion":{"retainDays":0}}}'
kubectl -n boutique delete postgres boutique-db --timeout 300s
same "erasing removes the backups from before and after" False "$(archived)"
echo "All checks passed."
