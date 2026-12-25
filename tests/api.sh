#!/usr/bin/env bash
# Runs granit against the current cluster, with the CloudNativePG CRDs but
# WITHOUT its operator: the script plays that part. No database is started.
# Use a throwaway cluster where granit is not already running.
set -euo pipefail
cd "$(dirname "$0")/.."
ns=granit-api-test

until_is() { # until_is <what> <expected> <kubectl args...>
  local what=$1 expected=$2 got=
  shift 2
  for _ in $(seq 60); do
    got=$(kubectl -n $ns "$@" 2>/dev/null || true)
    [[ $got == "$expected" ]] && echo "ok   $what" && return
    sleep 0.5
  done
  echo "FAIL $what: expected '$expected', got '$got'"; exit 1
}
condition() { echo "jsonpath={.status.conditions[?(@.type==\"$1\")].status} {.status.conditions[?(@.type==\"$1\")].reason}"; }
apply() { sed "s/namespace: boutique/namespace: $ns/; $1" examples/postgres.yaml | kubectl apply -f - >/dev/null; }
healthy="Cluster in healthy state"
engine() { # engine <name> <phase>
  local generation ready=null status=False reason=ClusterIsNotReady message="Cluster Is Not Ready"
  [[ $2 == "$healthy" ]] && ready=1 status=True reason=ClusterIsReady message="Cluster is Ready"
  generation=$(kubectl -n $ns get cluster "$1" -o 'jsonpath={.metadata.generation}')
  kubectl -n $ns patch cluster "$1" --subresource status --type merge -p "{\"status\":{\"phase\":\"$2\",\"readyInstances\":$ready,\"conditions\":[{\"type\":\"Ready\",\"status\":\"$status\",\"observedGeneration\":$generation,\"reason\":\"$reason\",\"message\":\"$message\",\"lastTransitionTime\":\"2026-01-01T00:00:00Z\"}]}}" >/dev/null
}
seen='jsonpath={.status.observedGeneration} {.status.conditions[?(@.type=="Ready")].observedGeneration}'

kubectl apply -f contract/ >/dev/null
kubectl wait --for condition=Established --timeout 60s crd postgreses.calada.cloud >/dev/null
for kind in backups scheduledbackups; do
  kubectl apply --server-side -f "https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/v1.31.0/config/crd/bases/postgresql.cnpg.io_$kind.yaml" >/dev/null
done
kubectl create namespace $ns >/dev/null
cargo build --quiet
# granit has to work without a source of metrics.
kubectl -n kube-system scale deploy/metrics-server --replicas 0 >/dev/null 2>&1 || true
# Everything but the Deployment: granit runs from this script.
python3 -c 'import sys; print("---".join(d for d in sys.stdin.read().split("\n---\n") if "kind: Deployment" not in d).replace("---", "\n---\n"))' <deploy/granit.yaml | kubectl apply -f - >/dev/null
# granit runs here with the rights it has once deployed, not with yours.
rights=$(mktemp)
kubectl config view --minify --raw -o json |
  python3 -c 'import json, sys; c = json.load(sys.stdin); c["users"][0]["user"]["as"] = "system:serviceaccount:granit:granit"; json.dump(c, sys.stdout)' >"$rights"
KUBECONFIG=$rights target/debug/granit & granit=$!
trap 'kill $granit 2>/dev/null; rm -f "$rights"; kubectl delete namespace $ns --wait=false >/dev/null' EXIT

apply ''
until_is "a cluster is created" "1 50Gi 4Gi" get cluster boutique-db -o 'jsonpath={.spec.instances} {.spec.storage.size} {.spec.resources.limits.memory}'
until_is "the database is starting" "False Starting" get postgres boutique-db -o "$(condition Ready)"
engine boutique-db "Setting up primary"
until_is "the engine's progress is reported" "Setting up primary" get postgres boutique-db -o 'jsonpath={.status.conditions[?(@.type=="Ready")].message}'
engine boutique-db "$healthy"
until_is "the database is ready" "True Running" get postgres boutique-db -o "$(condition Ready)"
until_is "the endpoint is published" "boutique-db-rw.$ns.svc:5432" get postgres boutique-db -o 'jsonpath={.status.endpoint.host}:{.status.endpoint.port}'
until_is "without a measure, no usage is reported" "" get postgres boutique-db -o 'jsonpath={.status.usage}'
until_is "missing backups are reported" "False NotConfigured" get postgres boutique-db -o "$(condition BackedUp)"

uid=$(kubectl -n $ns get cluster boutique-db -o 'jsonpath={.metadata.uid}')
apply 's/50Gi/80Gi/; s/4Gi/8Gi/'
until_is "a resize reaches the same cluster" "80Gi 8Gi $uid" get cluster boutique-db -o 'jsonpath={.spec.storage.size} {.spec.resources.limits.memory} {.metadata.uid}'
until_is "it is not ready for the resize yet" "2 1" get postgres boutique-db -o "$seen"
until_is "but still runs" "True Running" get postgres boutique-db -o "$(condition Ready)"
engine boutique-db "Primary instance is being restarted without a switchover"
until_is "the resize restarts it" "False Starting" get postgres boutique-db -o "$(condition Ready)"
engine boutique-db "$healthy"
until_is "it runs again" "True Running" get postgres boutique-db -o "$(condition Ready)"
until_is "with the resize" "2 2" get postgres boutique-db -o "$seen"
kubectl -n $ns patch cluster boutique-db --type merge -p '{"spec":{"instances":3}}' >/dev/null
until_is "a manual change is undone" "1" get cluster boutique-db -o 'jsonpath={.spec.instances}'
engine boutique-db "$healthy"

sleep 3
before=$(kubectl -n $ns get postgres boutique-db -o 'jsonpath={.metadata.resourceVersion}')
sleep 5
until_is "granit is quiet when nothing changes" "$before" get postgres boutique-db -o 'jsonpath={.metadata.resourceVersion}'

kubectl -n $ns delete postgres boutique-db >/dev/null
sleep 3
until_is "deleting a database keeps its data" "$uid" get cluster boutique-db -o 'jsonpath={.metadata.uid}'
apply 's/50Gi/80Gi/; s/4Gi/8Gi/'
until_is "creating it again finds the data" "True Running" get postgres boutique-db -o "$(condition Ready)"
until_is "in the same cluster" "$uid" get cluster boutique-db -o 'jsonpath={.metadata.uid}'

apply 's/name: boutique-db/name: old/; s/"18"/"17"/'
until_is "PostgreSQL 17 starts" "True Applied" get postgres old -o "$(condition Accepted)"
engine old "$healthy"
kubectl -n $ns patch postgres old --type merge -p '{"spec":{"version":"18"}}' >/dev/null
until_is "an upgrade is refused" "False UpgradeNotSupported" get postgres old -o "$(condition Accepted)"
until_is "and the database still runs" "True Running 17" get postgres old -o "$(condition Ready) {.status.version}"

kubectl -n $ns create -f - >/dev/null <<Y
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata: { name: theirs }
spec: { instances: 2, storage: { size: 1Gi } }
Y
apply 's/name: boutique-db/name: theirs/'
until_is "someone else's cluster is refused" "False NameTaken" get postgres theirs -o "$(condition Ready)"
until_is "and left untouched" "2 1Gi" get cluster theirs -o 'jsonpath={.spec.instances} {.spec.storage.size}'

apply $'s/name: boutique-db/name: copy/; s/^spec:/&\\\n  restoreFrom: { name: boutique-db }/'
until_is "a restore without a backup storage is refused" "False RestoreStorageUnavailable" get postgres copy -o "$(condition Ready)"
until_is "and creates nothing" "" get cluster copy --ignore-not-found -o name
echo "All checks passed."
