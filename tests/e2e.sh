#!/usr/bin/env bash
# From an empty k3d cluster to a query in a real database.
# Needs docker, k3d and kubectl, and a k3d cluster named granit, or $K3D_CLUSTER.
# Set $CNPG_MANIFEST to test another version of CloudNativePG.
set -euo pipefail
cd "$(dirname "$0")/.."
cnpg=1.31.0
barman=0.16.0
cert_manager=1.22.0
k3d=${K3D_CLUSTER:-granit}
KUBECONFIG=$(k3d kubeconfig write "$k3d")
export KUBECONFIG
trap '[[ $? == 0 ]] || { kubectl -n boutique get postgres,cluster,pods -o wide; kubectl -n boutique describe postgres; kubectl -n granit logs deploy/granit --tail 50; }' EXIT

docker build -t granit:dev .
k3d image import granit:dev --cluster "$k3d"
kubectl apply --server-side -f "${CNPG_MANIFEST:-https://github.com/cloudnative-pg/cloudnative-pg/releases/download/v$cnpg/cnpg-$cnpg.yaml}"
kubectl apply --server-side -f "https://github.com/cert-manager/cert-manager/releases/download/v$cert_manager/cert-manager.yaml"
kubectl -n cnpg-system rollout status deploy/cnpg-controller-manager --timeout 180s
kubectl -n cert-manager rollout status deploy/cert-manager-webhook --timeout 180s
# cert-manager can refuse for a few seconds after it is ready.
tries=0
until kubectl apply --server-side -f "https://github.com/cloudnative-pg/plugin-barman-cloud/releases/download/v$barman/manifest.yaml"; do
  ((++tries < 30))
  sleep 2
done
kubectl -n cnpg-system rollout status deploy/barman-cloud --timeout 180s
kubectl apply -f contract/
# It fails at once on a CRD that has no status yet.
tries=0
until kubectl wait --for condition=Established --timeout 60s crd postgreses.calada.cloud deletedservices.calada.cloud; do
  ((++tries < 10))
  sleep 1
done
kubectl apply -f tests/storage.yaml
kubectl -n storage rollout status deploy/rustfs --timeout 120s
postgres=$(grep -o 'ghcr.io/cloudnative-pg/postgresql:18[^"]*' src/cluster.rs)
s3() { # s3 <python using s3> : as the platform
  kubectl -n storage exec -i tools -- python3 -c "import boto3; s3 = boto3.client('s3', endpoint_url='http://rustfs:9000', region_name='us-east-1', aws_access_key_id='platform-test', aws_secret_access_key='platform-test-secret'); $1"
}
kubectl -n storage run tools --image "$postgres" --command -- sleep infinity
kubectl -n storage wait --for condition=Ready --timeout 180s pod/tools
s3 "s3.create_bucket(Bucket='backups'); s3.put_object(Bucket='backups', Key='other/other-db/base', Body=b'theirs')"
kubectl apply -f deploy/granit.yaml
kubectl -n granit rollout status deploy/granit --timeout 120s

kubectl create namespace boutique
sed 's/cpu: "2"/cpu: 250m/; s/4Gi/512Mi/; s/50Gi/1Gi/' examples/postgres.yaml | kubectl apply -f -
kubectl -n boutique wait --for condition=Ready --timeout 300s postgres/boutique-db

host=$(kubectl -n boutique get postgres boutique-db -o 'jsonpath={.status.endpoint.host}')
password=$(kubectl -n boutique get secret boutique-db-app -o 'jsonpath={.data.password}' | base64 -d)
kubectl -n boutique run client --image "$postgres" --env "PGPASSWORD=$password" --command -- sleep infinity
kubectl -n boutique wait --for condition=Ready --timeout 60s pod/client
expect() {
  local answer
  answer=$(kubectl -n boutique exec client -- env "PGPASSWORD=$password" bash -c \
    'for _ in {1..20}; do pg_isready -q -t 1 -h "$0" && break; sleep 0.5; done; psql -h "$0" -U app -d app -Atc "$1"' "$host" "$3") || true
  [[ $answer == *"$2"* ]] || { echo "FAIL $1: $answer"; exit 1; }
  echo "ok   $1"
}
same() {
  [[ $3 == "$2" ]] || { echo "FAIL $1: expected '$2', got '$3'"; exit 1; }
  echo "ok   $1"
}
cluster() { kubectl -n boutique get cluster boutique-db -o 'jsonpath={.metadata.uid}'; }
row="select 'found ' || name from orders where id = 1"

expect "a real database answers at $host" "hello from 18" "select 'hello from ' || current_setting('server_version_num')::int / 10000"
expect "a row is written" "INSERT 0 1" "create table orders (id int, name text); insert into orders values (1, 'granite')"
uid=$(cluster)

kubectl -n boutique wait --for condition=BackedUp --timeout 300s postgres/boutique-db
last=$(kubectl -n boutique get postgres boutique-db -o 'jsonpath={.status.lastBackupAt}')
same "the last backup is the one the engine confirms" "$last" "$(kubectl -n boutique get backups -o 'jsonpath={.items[0].status.stoppedAt}')"
[[ $(s3 "print([o['Key'] for o in s3.list_objects_v2(Bucket='backups', Prefix='boutique/')['Contents']])") == *data.tar.gz* ]] || { echo "FAIL the backup is in the bucket"; exit 1; }
echo "ok   the backup is in the bucket, taken at $last"
key() { kubectl -n boutique get secret granit-backup -o "jsonpath={.data.$1}" | base64 -d; }
as_project() { # as_project <python using s3> : with the credentials of boutique
  kubectl -n storage exec -i tools -- env "K=$(key ACCESS_KEY_ID)" "S=$(key SECRET_ACCESS_KEY)" "T=$(key SESSION_TOKEN)" python3 -c "import boto3, os; s3 = boto3.client('s3', endpoint_url='http://rustfs:9000', region_name='us-east-1', aws_access_key_id=os.environ['K'], aws_secret_access_key=os.environ['S'], aws_session_token=os.environ['T']); $1" 2>&1 || true
}
[[ $(as_project "print(len(s3.list_objects_v2(Bucket='backups', Prefix='boutique/')['Contents']) > 0)") == True ]] || { echo "FAIL a project reads its own backups"; exit 1; }
[[ $(as_project "print(s3.get_object(Bucket='backups', Key='other/other-db/base')['Body'].read())") == *AccessDenied* ]] || { echo "FAIL a project cannot read the backups of another"; exit 1; }
echo "ok   a project reads its own backups and not those of another"

kubectl -n boutique patch postgres boutique-db --type merge -p '{"spec":{"backup":{"schedule":"30 1 * * *","retentionDays":30}}}'
kubectl -n boutique wait --for 'jsonpath={.spec.schedule}=0 30 1 * * *' --timeout 30s scheduledbackup/boutique-db
kubectl -n boutique wait --for 'jsonpath={.spec.retentionPolicy}=30d' --timeout 30s objectstore/boutique-db
same "a new schedule and retention reach the same cluster" "$uid" "$(cluster)"

kubectl -n boutique patch postgres boutique-db --type merge -p '{"spec":{"resources":{"memory":"768Mi"}}}'
kubectl -n boutique wait --for condition=Ready --timeout 300s postgres/boutique-db
same "the database has more memory" 768Mi "$(kubectl -n boutique get pods -l cnpg.io/cluster=boutique-db -o 'jsonpath={.items[*].spec.containers[0].resources.limits.memory}')"
expect "the row survives a memory increase" "found granite" "$row"

kubectl -n boutique delete postgres boutique-db --timeout 30s
kubectl -n boutique wait --for condition=cnpg.io/hibernation --timeout 120s cluster/boutique-db
same "a deleted database has no pod left" "" "$(kubectl -n boutique get pods -l cnpg.io/cluster=boutique-db -o name)"
echo "ok   it can be recovered until $(kubectl -n boutique get deletedservice postgres-boutique-db -o 'jsonpath={.status.eraseAt}' | grep .)"
sed 's/cpu: "2"/cpu: 250m/; s/4Gi/512Mi/; s/50Gi/1Gi/' examples/postgres.yaml | kubectl apply -f -
kubectl -n boutique wait --for 'jsonpath={.status.conditions[?(@.type=="Accepted")].reason}=NameTaken' --timeout 30s postgres/boutique-db
kubectl -n boutique delete postgres boutique-db --timeout 30s
echo "ok   a new database cannot take its name"
kubectl -n boutique patch deletedservice postgres-boutique-db --type merge -p '{"spec":{"recover":true}}'
kubectl -n boutique wait --for delete --timeout 30s deletedservice/postgres-boutique-db
kubectl -n boutique wait --for condition=Ready --timeout 300s postgres/boutique-db
expect "the row is back after a recovery" "found granite" "$row"
same "in the same cluster, with the same memory and no access" "$uid 768Mi " "$(cluster) $(kubectl -n boutique get postgres boutique-db -o 'jsonpath={.spec.resources.memory} {.spec.access}')"

kubectl create -f - <<'Y'
apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata: { name: with-the-row, namespace: boutique }
spec: { cluster: { name: boutique-db }, method: plugin, pluginConfiguration: { name: barman-cloud.cloudnative-pg.io } }
Y
kubectl -n boutique wait --for 'jsonpath={.status.phase}=completed' --timeout 180s backup/with-the-row
expect "a second row is written after the backup" "INSERT 0 1" "insert into orders values (2, 'later')"
source_pod() { kubectl -n boutique get pod boutique-db-1 -o 'jsonpath={.metadata.uid} {.status.containerStatuses[0].restartCount}'; }
before=$(source_pod)
copy() { # copy <name> <restoreFrom>
  sed "s/name: boutique-db/name: $1/; s/cpu: \"2\"/cpu: 250m/; s/4Gi/512Mi/; s/50Gi/1Gi/; s/^spec:/&\\n  restoreFrom: { $2 }/" examples/postgres.yaml | kubectl apply -f -
}
copy boutique-db-copy "name: boutique-db"
copy too-early 'name: boutique-db, at: "2026-01-01T00:00:00Z"'
kubectl -n boutique wait --for 'jsonpath={.status.conditions[?(@.type=="Accepted")].reason}=NoBackupToRestore' --timeout 30s postgres/too-early
same "a restore from before the first backup creates nothing" "" "$(kubectl -n boutique get cluster too-early --ignore-not-found -o name)"
kubectl -n boutique wait --for condition=Ready --timeout 300s postgres/boutique-db-copy
source_host=$host source_password=$password
host=$(kubectl -n boutique get postgres boutique-db-copy -o 'jsonpath={.status.endpoint.host}')
for _ in {1..20}; do
  answer=$(kubectl -n boutique exec client -- env PGCONNECT_TIMEOUT=2 "PGPASSWORD=$password" psql -h "$host" -U app -d app -Atc "select 'opened'" 2>&1) || true
  [[ $answer == *opened* || $answer == *"password authentication failed"* ]] && break
  sleep 0.5
done
[[ $answer == *"password authentication failed"* ]] || { echo "FAIL the password of the source does not open the copy: $answer"; exit 1; }
echo "ok   the password of the source does not open the copy"
password=$(kubectl -n boutique get secret boutique-db-copy-app -o 'jsonpath={.data.password}' | base64 -d)
expect "the copy has the row of the backup, and only that one" "1 granite" "select count(*) || ' ' || min(name) from orders"
expect "a row is written to the copy" "INSERT 0 1" "insert into orders values (3, 'copy')"
host=$source_host password=$source_password
expect "it does not appear in the source" "0 left" "select count(*) || ' left' from orders where id = 3"
same "the source was not restarted" "$before" "$(source_pod)"
kubectl -n boutique wait --for condition=BackedUp --timeout 300s postgres/boutique-db-copy
echo "ok   the copy has its own backups"

left() { # left <name> : what is left of a database, in the cluster and in the bucket
  kubectl -n boutique get "cluster/$1" "objectstore/$1" "postgres/$1" "deletedservice/postgres-$1" --ignore-not-found -o name
  kubectl -n boutique get pods,pvc,secrets -l "cnpg.io/cluster=$1" -o name
  s3 "print(*{o['Key'].split('/')[1] for o in s3.list_objects_v2(Bucket='backups', Prefix='boutique/').get('Contents', []) if o['Key'].split('/')[1].rpartition('-')[0] == '$1'})" | grep . || true
}
erased() { # erased <name>
  for _ in {1..60}; do [[ -z $(left "$1") ]] && return; sleep 2; done
  echo "FAIL $1 is erased: $(left "$1")"; exit 1
}
kubectl -n boutique patch postgres boutique-db-copy --type merge -p '{"spec":{"deletion":{"retainDays":0}}}'
[[ $(left boutique-db-copy) == *boutique-db-copy-1* ]] || { echo "FAIL the copy has a volume and backups before it is erased"; exit 1; }
source_backups=$(left boutique-db)
kubectl -n boutique delete postgres boutique-db-copy --timeout 180s
erased boutique-db-copy
echo "ok   without a retention, the cluster, its volume and its backups are erased"
same "nothing of the other database is erased" "$source_backups" "$(left boutique-db)"

usage() { kubectl -n boutique get postgres boutique-db -o "jsonpath={.status.usage.$1}"; }
kubectl -n boutique wait --for 'jsonpath={.status.usage.memory}' --timeout 420s postgres/boutique-db
kubectl -n boutique wait --for 'jsonpath={.status.usage.measuredAt}' --timeout 10s postgres/boutique-db
echo "ok   the use is reported: $(usage cpu) CPU, $(usage memory) memory, $(usage storage) storage at $(usage measuredAt)"

# Restarting the store forgets every temporary credential: only new ones work.
forgotten=$(key ACCESS_KEY_ID)
kubectl -n storage rollout restart deploy/rustfs
kubectl -n storage rollout status deploy/rustfs --timeout 120s
# A pod can be ready before its Service leads to it.
tries=0
until s3 "s3.create_bucket(Bucket='backups')"; do
  ((++tries < 10))
  sleep 1
done
kubectl -n granit rollout restart deploy/granit
kubectl -n granit rollout status deploy/granit --timeout 120s
for _ in {1..30}; do [[ $(key ACCESS_KEY_ID) != "$forgotten" ]] && break; sleep 1; done
# The plugin keeps a Secret in memory for 10 seconds.
sleep 10
kubectl create -f - <<'Y'
apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata: { name: after-renewal, namespace: boutique }
spec: { cluster: { name: boutique-db }, method: plugin, pluginConfiguration: { name: barman-cloud.cloudnative-pg.io } }
Y
kubectl -n boutique wait --for 'jsonpath={.status.phase}=completed' --timeout 300s backup/after-renewal
echo "ok   the running database uses the renewed credentials"

mkdir -p target/identity
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=identity -addext basicConstraints=critical,CA:FALSE -addext subjectAltName=DNS:identity.storage.svc \
  -keyout target/identity/key.pem -out target/identity/cert.pem 2>/dev/null
issuer=https://identity.storage.svc:8443/realms/calada
base64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
modulus=$(openssl rsa -in target/identity/key.pem -noout -modulus | cut -d= -f2 | python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex(sys.stdin.read()))' | base64url)
token() { # token <sub> <groups>
  local now signed
  now=$(date +%s)
  signed=$(printf '{"alg":"RS256","kid":"test"}' | base64url).$(printf '{"iss":"%s","sub":"%s","aud":["granit"],"typ":"Bearer","exp":%s,"groups":%s}' "$issuer" "$1" $((now + 600)) "$2" | base64url)
  echo "$signed.$(printf %s "$signed" | openssl dgst -sha256 -sign target/identity/key.pem -binary | base64url)"
}
as() { # as <token> <role> <sql>
  kubectl -n boutique exec -i client -- python3 - "$2" "$1" "$3" <tests/connect.py
}
granted() { # granted : waits until the last access list is in force
  local generation
  generation=$(kubectl -n boutique get postgres boutique-db -o 'jsonpath={.metadata.generation}')
  for _ in {1..90}; do
    [[ $(kubectl -n boutique get postgres boutique-db -o 'jsonpath={range .status.conditions[?(@.type=="AccessGranted")]}{.status} {.observedGeneration}{end}') == "True $generation" ]] && return
    sleep 2
  done
  echo "FAIL the access list is in force"; exit 1
}
kubectl -n storage create secret generic identity --from-file target/identity/key.pem --from-file target/identity/cert.pem \
  --from-literal "openid-configuration={\"issuer\":\"$issuer\",\"jwks_uri\":\"$issuer/keys\"}" \
  --from-literal "keys={\"keys\":[{\"kid\":\"test\",\"kty\":\"RSA\",\"n\":\"$modulus\",\"e\":\"AQAB\"}]}"
sed "s|IMAGE|$postgres|" tests/identity.yaml | kubectl apply -f -
kubectl -n storage wait --for condition=Ready --timeout 60s pod/identity

lea=01a2ab61-5748-787a-9830-0658b4b66348 paul=01a2ab61-5748-787a-9830-000000000002
kubectl -n boutique patch postgres boutique-db --type merge -p "{\"spec\":{\"access\":[{\"kind\":\"User\",\"name\":\"$lea\",\"role\":\"read\"}]}}"
kubectl -n boutique wait --for 'jsonpath={.status.conditions[?(@.type=="AccessGranted")].reason}=NotConfigured' --timeout 30s postgres/boutique-db
kubectl -n granit create configmap identity --from-literal "IDENTITY_ISSUER=$issuer" --from-file IDENTITY_CA=target/identity/cert.pem
kubectl -n granit rollout restart deploy/granit
kubectl -n granit rollout status deploy/granit --timeout 60s
granted
same "a database that exists opens with an identity" "found granite" "$(as "$(token $lea '[]')" read "$row")"
same "read cannot write" "permission denied for table orders" "$(as "$(token $lea '[]')" read "delete from orders")"
refused='OAuth bearer authentication failed for user "read"'
same "somebody who is not listed is refused" "$refused" "$(as "$(token $paul '["/example/web"]')" read "$row")"
for mode in require disable; do
  answer=$(kubectl -n boutique exec client -- env "PGPASSWORD=$password" "PGSSLMODE=$mode" psql -h "$host" -U app -d app -Atc "$row" 2>&1) || true
  [[ $answer != *"found granite"* ]] || { echo "FAIL the password opens nothing any more"; exit 1; }
done
echo "ok   the password opens nothing any more"
before=$(source_pod)
kubectl -n boutique patch postgres boutique-db --type merge -p '{"spec":{"access":[{"kind":"Group","name":"/example/web","role":"admin"}]}}'
granted
same "a person who was removed is refused" "$refused" "$(as "$(token $lea '[]')" read "$row")"
same "a member of a group administers the database" "app" "$(as "$(token $paul '["/example/web"]')" app "create table notes (id int); select tableowner from pg_tables where tablename = 'notes'")"
same "a new access list does not restart the database" "$before" "$(source_pod)"

external() { kubectl -n boutique get postgres boutique-db -o 'jsonpath={.status.externalEndpoint.host}'; }
same "without the setting, nothing opens outside the cluster" " 0" "$(external) $(kubectl get services -A -l cnpg.io/cluster -o json | python3 -c 'import json, sys; print(sum(s["spec"]["type"] == "LoadBalancer" for s in json.load(sys.stdin)["items"]))')"
mkdir -p target/authority
certify() { # certify <name> <signer, or nothing>
  openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=$1" -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign \
    ${2:+-CA "target/authority/$2.pem" -CAkey "target/authority/$2.key"} -keyout "target/authority/$1.key" -out "target/authority/$1.pem" 2>/dev/null
}
certify root ""
certify intermediate root
cat target/authority/intermediate.pem target/authority/root.pem >target/authority/chain.pem
kubectl -n cert-manager create secret tls databases --cert target/authority/chain.pem --key target/authority/intermediate.key
tries=0
until kubectl apply -f - <<<'{"apiVersion": "cert-manager.io/v1", "kind": "ClusterIssuer", "metadata": {"name": "databases"}, "spec": {"ca": {"secretName": "databases"}}}'; do
  ((++tries < 30))
  sleep 2
done
kubectl -n granit create configmap external-access --from-literal EXTERNAL_DOMAIN=db.example.org --from-literal EXTERNAL_ISSUER=databases \
  --from-file EXTERNAL_CA=target/authority/root.pem
kubectl -n granit rollout restart deploy/granit
kubectl -n granit rollout status deploy/granit --timeout 60s
kubectl -n boutique wait --for condition=Reachable --timeout 180s postgres/boutique-db
same "the outside address is published" boutique-db.boutique.db.example.org "$(external)"
address=$(kubectl -n boutique get service boutique-db-external -o 'jsonpath={.status.loadBalancer.ingress[0].ip}')
outside() { # outside <host> <command...> : from a machine that is not in the cluster
  local name=$1
  shift
  docker run --rm -i --network "k3d-$k3d" --add-host "$name:$address" -v "$PWD/target/authority/root.pem:/root.pem:ro" \
    -e "HOST=$name" -e AUTHORITY=/root.pem -e "PGPASSWORD=$password" "$postgres" "$@"
}
token_outside() { outside "$1" python3 - app "$(token $paul '["/example/web"]')" "$row" <tests/connect.py; }
for _ in {1..30}; do
  answer=$(token_outside boutique-db.boutique.db.example.org) || true
  [[ $answer == "found granite" ]] && break
  sleep 2
done
same "an identity opens it from outside, with a verified certificate" "found granite" "$answer"
answer=$(token_outside other-db.boutique.db.example.org)
[[ $answer == *"ostname mismatch"* ]] || { echo "FAIL another name is refused: $answer"; exit 1; }
echo "ok   another name is refused"
answer=$(outside boutique-db.boutique.db.example.org psql "host=boutique-db.boutique.db.example.org user=app dbname=app sslmode=verify-full sslrootcert=/root.pem require_auth=scram-sha-256" -Atc "$row" 2>&1) || true
[[ $answer == *"authentication method requirement"* ]] || { echo "FAIL the password is refused from outside: $answer"; exit 1; }
echo "ok   the password is refused from outside"
same "the address inside the cluster keeps working" "found granite" "$(as "$(token $paul '["/example/web"]')" app "$row")"
same "opening to the outside does not restart the database" "$before" "$(source_pod)"

kubectl -n granit delete configmap identity
kubectl -n granit rollout restart deploy/granit
kubectl -n granit rollout status deploy/granit --timeout 60s
kubectl -n boutique wait --for delete --timeout 60s service/boutique-db-external
for _ in {1..60}; do
  kubectl -n boutique exec client -- env "PGPASSWORD=$password" psql -h "$host" -U app -d app -Atc "$row" >/dev/null 2>&1 && break
  sleep 2
done
expect "without an identity provider, the password works again" "found granite" "$row"
same "but only inside the cluster" "" "$(external)$(kubectl -n boutique get service boutique-db-external --ignore-not-found -o name)"

kubectl -n boutique delete postgres boutique-db --timeout 30s
kubectl -n boutique wait --for condition=cnpg.io/hibernation --timeout 180s cluster/boutique-db
kubectl -n granit scale deploy/granit --replicas 0
kubectl -n granit wait --for delete pod -l app.kubernetes.io/name=granit --timeout 60s
old=$(kubectl -n boutique get deletedservice postgres-boutique-db -o json | python3 -c 'import json, sys, datetime as d; s = json.load(sys.stdin); m = s["metadata"]; s["metadata"] = {k: m[k] for k in ("name", "namespace", "labels", "annotations")}; s["spec"]["deletedAt"] = (d.datetime.now(d.timezone.utc) - d.timedelta(days=8)).strftime("%Y-%m-%dT%H:%M:%SZ"); del s["status"]; print(json.dumps(s))')
kubectl -n boutique delete deletedservice postgres-boutique-db
kubectl create -f - <<<"$old"
[[ $(left boutique-db) == *persistentvolumeclaim* ]] || { echo "FAIL the data outlives the deadline while granit is stopped"; exit 1; }
kubectl -n granit scale deploy/granit --replicas 1
erased boutique-db
echo "ok   a deadline that passed while granit was stopped erases the data at its next start"
same "nothing is left of its permissions" "" "$(kubectl -n boutique get databases.postgresql.cnpg.io -o name)"
