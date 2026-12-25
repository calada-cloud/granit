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
stopped() { # stopped <name> : the engine has no pod left
  kubectl -n $ns patch cluster "$1" --subresource status --type merge -p '{"status":{"readyInstances":0,"conditions":[{"type":"cnpg.io/hibernation","status":"True","reason":"Hibernated","message":"Cluster has been hibernated","lastTransitionTime":"2026-01-01T00:00:00Z"}]}}' >/dev/null
}
hibernation='jsonpath={.metadata.uid} {.metadata.annotations.cnpg\.io/hibernation}'
seen='jsonpath={.status.observedGeneration} {.status.conditions[?(@.type=="Ready")].observedGeneration}'

kubectl apply -f contract/ >/dev/null
# It fails at once on a CRD that has no status yet.
tries=0
until kubectl wait --for condition=Established --timeout 60s crd postgreses.calada.cloud deletedservices.calada.cloud >/dev/null; do
  ((++tries < 10))
  sleep 1
done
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
until_is "and so is a missing identity provider" "False NotConfigured" get postgres boutique-db -o "$(condition AccessGranted)"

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

kubectl -n $ns delete postgres boutique-db --timeout 20s >/dev/null
until_is "deleting a database stops it and keeps its data" "$uid on" get cluster boutique-db -o "$hibernation"
stopped boutique-db
deadline=$(kubectl -n $ns get deletedservice postgres-boutique-db -o json | python3 -c 'import json, sys, datetime as d; s = json.load(sys.stdin)["spec"]; assert "access" not in s["source"]["spec"]; print((d.datetime.fromisoformat(s["deletedAt"]) + d.timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ"))')
until_is "its data is kept for 7 days" "$deadline" get deletedservice postgres-boutique-db -o 'jsonpath={.status.eraseAt}'
apply ''
until_is "its name is taken" "False NameTaken" get postgres boutique-db -o "$(condition Accepted)"
kubectl -n $ns patch deletedservice postgres-boutique-db --type merge -p '{"spec":{"recover":true}}' >/dev/null
sleep 2
until_is "a recovery does not replace the one that took it" "$uid on" get cluster boutique-db -o "$hibernation"
kubectl -n $ns delete postgres boutique-db --timeout 20s >/dev/null
until_is "once it is gone, the recovery starts the same cluster" "$uid off" get cluster boutique-db -o "$hibernation"
until_is "with its resources and no access" "80Gi 8Gi " get postgres boutique-db -o 'jsonpath={.spec.resources.storage} {.spec.resources.memory} {.spec.access}'
until_is "and no deleted service is left" "" get deletedservices -o name
engine boutique-db "$healthy"
until_is "the recovered database is ready" "True Running" get postgres boutique-db -o "$(condition Ready)"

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
kubectl -n $ns patch postgres theirs --type merge -p '{"spec":{"deletion":{"retainDays":0}}}' >/dev/null
kubectl -n $ns delete postgres theirs --timeout 20s >/dev/null
sleep 2
until_is "even when the Postgres is deleted" "theirs " get cluster theirs -o 'jsonpath={.metadata.name} {.metadata.annotations}'
until_is "which leaves no deleted service" "" get deletedservices -o name

apply $'s/name: boutique-db/name: copy/; s/^spec:/&\\\n  restoreFrom: { name: boutique-db }/'
until_is "a restore without a backup storage is refused" "False RestoreStorageUnavailable" get postgres copy -o "$(condition Ready)"
until_is "and creates nothing" "" get cluster copy --ignore-not-found -o name

kubectl -n $ns delete postgres old --timeout 20s >/dev/null
kubectl -n $ns patch deletedservice postgres-old --type merge -p '{"spec":{"recover":true}}' >/dev/null
until_is "a recovery after a refused upgrade is accepted, in 17" "True Applied 17" get postgres old -o "$(condition Accepted) {.spec.version}"
kubectl -n $ns patch postgres old --type merge -p '{"spec":{"deletion":{"retainDays":0}}}' >/dev/null
kubectl -n $ns delete postgres old --wait=false >/dev/null
until_is "without a retention, the database is stopped first" "true on" get cluster old -o 'jsonpath={.metadata.annotations.calada\.cloud/erasing} {.metadata.annotations.cnpg\.io/hibernation}'
until_is "it is not erased while it has pods" "postgres.calada.cloud/old" get postgres old -o name
stopped old
until_is "then its cluster is erased" "" get cluster old --ignore-not-found -o name
until_is "and the Postgres leaves" "" get postgres old --ignore-not-found -o name
until_is "without a deleted service" "" get deletedservices -o name

kubectl delete namespace $ns --wait=false >/dev/null
until_is "deleting the namespace of a running database does not hang" "False False" get namespace $ns -o 'jsonpath={.status.conditions[?(@.type=="NamespaceContentRemaining")].status} {.status.conditions[?(@.type=="NamespaceFinalizersRemaining")].status}'
until_is "and leaves nothing" "" get postgres,cluster,deletedservices -o name
echo "All checks passed."
