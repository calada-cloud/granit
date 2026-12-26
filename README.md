# granit

The PostgreSQL service of [Calada](https://github.com/calada-cloud), the open source internal cloud.

granit is a Kubernetes operator written in Rust with [kube-rs](https://kube.rs). It turns a `Postgres` resource into a running database, using [CloudNativePG](https://cloudnative-pg.io).

> **Status: early skeleton.**

## Features

| Feature | Status |
|---|---|
| Create a PostgreSQL 17 or 18 database | Available |
| Change CPU, memory, storage or the number of copies | Available |
| Report the CPU, memory and storage really used | Available |
| Nightly backups | Available |
| Restore into a new database, without touching the original | Available |
| Recover a deleted database for 7 days, then erase it | Available |
| Access by FerrisKey identity, without shared passwords, on PostgreSQL 18 | Available |
| Open databases from outside the cluster, by identity only | Available |
| Major version upgrades | Not supported yet |

## How it works

```
Postgres resource ──▶ granit ──▶ CloudNativePG Cluster ──▶ PostgreSQL
        ▲                │
        └──── status ────┘
```

granit compares what was requested with what exists, then closes the gap. It has two limits by design:

- **Quotas** belong to the `api` service.
- **The `Postgres` and `DeletedService` resources** are defined in the `contracts` repository. The files in [`contract/`](contract) are copies.

## Quick start

You need Docker, k3d and kubectl.

```sh
k3d cluster create granit --image rancher/k3s:v1.36.8-k3s1
./tests/e2e.sh
```

The script installs CloudNativePG, its Barman Cloud plugin and granit, creates the `boutique-db` database in the `boutique` namespace and runs a query against it.

While a database has nobody in `spec.access`, it opens with the password of the `<name>-app` secret:

```sh
kubectl -n boutique get secret boutique-db-app -o 'jsonpath={.data.password}' | base64 -d
```

To remove everything:

```sh
k3d cluster delete granit
```

## Installing a published version

The image is `ghcr.io/calada-cloud/granit`, for `linux/amd64` and `linux/arm64`. Every commit of `main` has a tag with its full SHA, every release `v1.2.3` has the tag `1.2.3`. A tag never moves.

These have to be installed first:

- [CloudNativePG](https://cloudnative-pg.io) 1.31.
- For backups, [cert-manager](https://cert-manager.io) 1.22, then the [Barman Cloud plugin](https://cloudnative-pg.io/plugin-barman-cloud/) 0.16, in the namespace of CloudNativePG.

Then, with `ref` set to a commit SHA of `main`:

```sh
ref=<commit SHA>
source=https://raw.githubusercontent.com/calada-cloud/granit/$ref
kubectl apply -f "$source/contract/postgres.yaml" -f "$source/contract/deleted-service.yaml"
curl -sSfL "$source/deploy/granit.yaml" | sed "s|granit:dev|ghcr.io/calada-cloud/granit:$ref|" | kubectl apply -f -
```

For a release, use `v1.2.3` in the two URLs and `1.2.3` as the image tag.

### Upgrading from a granit without the plugin

Up to `b0bd179`, granit let CloudNativePG write the backups itself. CloudNativePG 1.32 cannot do that any more, so the order matters:

1. Stay on CloudNativePG 1.31, and install cert-manager and the plugin.
2. Upgrade granit. **Every database that is backed up restarts once**, to get the container of the plugin.
3. Check that no cluster is left on the old setting. Clusters of deleted databases can be: they move when they are recovered.

   ```sh
   kubectl get clusters.postgresql.cnpg.io -A -l app.kubernetes.io/managed-by=granit \
     -o jsonpath='{range .items[?(@.spec.backup.barmanObjectStore)]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}'
   ```

4. Upgrade CloudNativePG once 1.32 is released.

If granit is upgraded before the plugin is installed, the databases keep the old setting and their backups go on, but their schedule is not updated. `BackedUp` is `False` with the reason `PluginNotInstalled`, and granit moves them in the minutes after the plugin is there.

The backups made before the upgrade stay in the same folder. They can be restored, and expire with the others.

## Status conditions

| Condition | Meaning |
|---|---|
| `Ready` | `True` when the database is running with all its copies. Its `observedGeneration` is the last request CloudNativePG has handled. |
| `Accepted` | `True` when the last request was applied. Otherwise, the message says why. |
| `BackedUp` | `True` when the last backup that finished succeeded. Otherwise, the message says why. Present when backups are enabled. |
| `AccessGranted` | `True` when every copy of the database applies the last access list. Otherwise, the message says why. Present when `spec.access` is not empty. |
| `Reachable` | `True` when the database has an address outside the cluster. Otherwise, the message says why. Present when access from outside is configured. |

granit refuses major version upgrades for now, and reports it in `Accepted`.

## Access by identity

People, applications and agents open a database with their FerrisKey account. The check is done inside PostgreSQL by [granit-oauth](https://github.com/calada-cloud/granit-oauth), which also says how to prepare the realm and how to connect with `psql`.

```sh
kubectl -n granit create configmap identity \
  --from-literal IDENTITY_ISSUER=https://id.example.org/realms/calada
kubectl -n granit rollout restart deploy/granit
```

| Optional setting | Default |
|---|---|
| `IDENTITY_AUDIENCE` | `granit`. It is both the client scope to ask for and the audience of the tokens. |
| `IDENTITY_CA` | The certificate authorities of the system. Otherwise, one or more certificates in PEM. |

It needs PostgreSQL 18, Kubernetes 1.35 and containerd 2.1.

> **This restarts every PostgreSQL 18 database once**, when granit has read the keys of the realm.

`name` in `spec.access` is what the token contains:

| `kind` | `name` |
|---|---|
| `User`, `Application`, `Agent` | The `sub` of the account, `01a2ab61-5748-787a-9830-0658b4b66348` |
| `Group` | The path of the group with its organization, `/example/web` |

| `role` | PostgreSQL role to connect with | What it opens |
|---|---|---|
| `read` | `read` | Reading every table |
| `write` | `write` | Reading and changing the rows of every table |
| `admin` | `app` | Everything in the database, its tables included |

What to know:

- **As soon as `spec.access` has one entry, the password of the `<name>-app` secret stops working** for new connections to that database. Emptying the list, or deleting and recovering the database, does not bring it back: nobody can connect until somebody is listed.
- Changing the list does not restart the database. When `AccessGranted` is `True` for the last generation, somebody who was removed cannot connect any more, and their open sessions are closed before their next query. A query that is running can last until its session is one hour old.
- Every session is closed after one hour, even during a query.
- Leaving a group in FerrisKey takes effect with the next token, and after one hour at most for a session that is open.
- granit reads the keys of the realm every 5 minutes. After a rotation, tokens signed with a new key can be refused until then.
- When `AccessGranted` is `False` with the reason `UnknownIdentity`, its message lists the names that nobody can have. The others are in force.
- If granit cannot read the keys the first time, nothing changes in the databases that exist, and a new database with a list opens for nobody until it can. Later, it keeps the last keys.
- Removing the `identity` ConfigMap and restarting granit brings the passwords back everywhere.

## Access from outside the cluster

Without this setting, no database can be reached from outside the cluster. With it, each database whose access list is in force gets an address, `<name>.<namespace>.<domain>`, and a certificate for that name. `status.externalEndpoint` says when it is there.

```sh
kubectl -n granit create configmap external-access \
  --from-literal EXTERNAL_DOMAIN=db.example.org \
  --from-literal EXTERNAL_ISSUER=letsencrypt \
  --from-file EXTERNAL_CA=authorities.pem
kubectl -n granit rollout restart deploy/granit
```

| Setting | Content |
|---|---|
| `EXTERNAL_DOMAIN` | The domain that the addresses are under. |
| `EXTERNAL_ISSUER` | The `ClusterIssuer` of cert-manager that signs the certificates. |
| `EXTERNAL_CA` | The root certificates that the issuer can lead to, in PEM. CloudNativePG needs them, and a public issuer does not provide them. |

The platform has to provide:

- The `identity` settings above. Without them, `external-access` is ignored.
- [cert-manager](https://cert-manager.io), with an issuer that workstations trust. `psql` then needs no file: `sslmode=verify-full sslrootcert=system`.
- Services of type `LoadBalancer`, with one address per database.
- The DNS. The service of each database has the `external-dns.alpha.kubernetes.io/hostname` annotation, which [ExternalDNS](https://github.com/kubernetes-sigs/external-dns) reads. granit does not check that the name resolves.

What to know:

- A database opens to the outside only when all its copies refuse passwords, so somebody has to be in `spec.access`. PostgreSQL 17 databases never open.
- Turning this on does not restart the databases. Their certificate changes, also inside the cluster: a client that checks it with `verify-full` has to use the outside name.
- **`EXTERNAL_CA` has to match the issuer.** Otherwise CloudNativePG refuses the certificate and stops handling changes to these databases, which keep running.
- Removing the `external-access` ConfigMap and restarting granit closes the addresses. If `identity` is removed, the addresses are closed before passwords work again.
- When a database is erased, cert-manager leaves its `<name>-external-tls` secret in the project, unless it runs with `--enable-certificate-owner-ref`.

## Backups

Backups go to a bucket that granit is told about when it is installed. Without one, databases run and `BackedUp` stays `False` with the reason `NotConfigured`.

The storage has to speak S3 **and** support the STS `AssumeRole` operation with a session policy. AWS S3 and RustFS do; `tests/e2e.sh` runs RustFS. The bucket has to exist.

```sh
kubectl -n granit create configmap backup-storage \
  --from-literal BACKUP_ENDPOINT=https://s3.example.org \
  --from-literal BACKUP_BUCKET=calada-backups
kubectl -n granit create secret generic backup-storage \
  --from-literal BACKUP_ACCESS_KEY_ID=... \
  --from-literal BACKUP_SECRET_ACCESS_KEY=...
kubectl -n granit rollout restart deploy/granit
```

| Optional setting | Default |
|---|---|
| `BACKUP_REGION` | `us-east-1` |
| `BACKUP_ROLE_ARN` | A placeholder. AWS needs a real role. |
| `BACKUP_STS_ENDPOINT` | `BACKUP_ENDPOINT` |
| `BACKUP_SESSION_SECONDS` | `43200`, 12 hours. On AWS, the role must allow it. |

**Who can read what.** The credentials of the bucket stay in the `granit` namespace. Each project gets temporary credentials in the `granit-backup` secret, which only open the folder `<bucket>/<namespace>/`. granit renews them halfway through their life, and the plugin reads the new ones at its next operation. A project can see the names of the objects of other projects, never their content: Barman has to check that the bucket exists, and S3 gives both with the same right.

If granit stays stopped for more than 6 hours, the credentials can expire. Backups then fail until it runs again.

**How they are made.** For each database, granit writes an `ObjectStore` with the same name, which the plugin reads. The plugin adds a container to each copy of the database. It requests 10m of CPU and 128Mi of memory on top of what the database reserves, and has no limit.

**Retention.** The plugin erases the backups older than `retentionDays` every 30 minutes. When backups are turned off, nothing is erased any more: the existing backups stay in the bucket until backups are turned on again, or until somebody removes them.

## Restoring

A `Postgres` with `spec.restoreFrom` starts as a copy of another database of the same namespace. See [`postgres-restore.yaml`](https://github.com/calada-cloud/contracts/blob/main/examples/postgres-restore.yaml) in `contracts`.

- `restoreFrom.name` alone restores the last backup that succeeded.
- `restoreFrom.at` restores the last backup that ended at that time or before. The changes made between that backup and `at` are not in the copy.

The original is not touched: granit only reads its backups. The copy has its own resources, backups and password. It needs the same PostgreSQL version as the original, and at least as much storage.

When nothing can be restored, no database is created and `Accepted` says why:

| Reason | Meaning |
|---|---|
| `RestoreSourceNotFound` | No database of that name in the namespace. |
| `NoBackupToRestore` | No backup succeeded, or none early enough. granit looks again every minute. |
| `RestoreVersionMismatch` | The original runs another PostgreSQL version. |
| `RestoreStorageUnavailable` | The backup storage is not configured, or cannot be opened. |
| `RestorePluginMissing` | The Barman Cloud plugin is not installed. |
| `RestoreWouldOverwrite` | Another database left its data under the name of the copy. |

## Usage

`status.usage` is what the database really uses, added up over all its copies. granit measures it every 5 minutes at most, while the database is running.

| Field | Where it comes from |
|---|---|
| `cpu`, `memory` | The metrics API of Kubernetes (`metrics.k8s.io`), served by metrics-server. The container of the backups is not counted. |
| `storage` | The CloudNativePG exporter of each copy, on port 9187: the size of the databases plus the write-ahead log. Logs and temporary files are not counted. |
| `measuredAt` | The time of the oldest measure in the total. |

The first measure waits up to 90 seconds for all the values. After that, a value that could not be measured for every copy is left out. When nothing can be measured, the last usage stays, with its date. A network policy that isolates the databases must let granit reach port 9187.

## Deleting a database

Deleting a `Postgres` stops its database and keeps its data for `spec.deletion.retainDays` days, 7 by default. Until then, a [`DeletedService`](contract/deleted-service.yaml) named `postgres-<name>` holds its place, and `status.eraseAt` says when the data goes.

To get the database back:

```sh
kubectl -n <namespace> patch deletedservice postgres-<name> --type merge -p '{"spec":{"recover":true}}'
```

It comes back with its data, version, copies and resources, and without any access. While the `DeletedService` exists, another `Postgres` of the same name is refused with the reason `NameTaken`. If one was created anyway, the recovery waits until it is deleted.

> **At `eraseAt`, granit permanently deletes the cluster, its volumes and its backups.** With `retainDays: 0`, it does so as soon as the `Postgres` is deleted, and there is no `DeletedService`.

What to know:

- CloudNativePG only stops a database that is healthy. One that is not, for example because one of its copies cannot start, keeps running until it is healthy again or erased.
- Backups are not erased while a copy is being restored from them.
- If the backup storage cannot be opened at the deadline, the cluster is erased and the `DeletedService` stays until the backups are too. With `retainDays: 0`, the `Postgres` stays instead.
- In a bucket with versioning, the old versions of the backups stay until a lifecycle rule removes them. A storage class with the reclaim policy `Retain` keeps the volumes.
- Deleting a namespace deletes its databases at once, without a retention. Their backups stay in the bucket.
- Deleting a `DeletedService` by hand cancels the erasing: the stopped cluster and its backups stay. A new `Postgres` with the same name and version gets that data back.
- Every `Postgres` has a finalizer, so it cannot be deleted while granit is stopped. Delete the databases before you uninstall granit.

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

`./tests/api.sh` runs granit against the Kubernetes API without starting a database. It needs kubectl, Python 3 and a throwaway cluster that has the CloudNativePG CRDs but neither its operator nor granit running.

`./tests/upgrade.sh` starts from the last granit without the plugin, and goes up to a build of CloudNativePG 1.32. It needs an empty k3d cluster named `granit-upgrade`.

### Updating the contract

The files in `contract/` are never edited here. To copy the current version of the `contracts` repository:

```sh
for copy in contract/*.yaml; do
  curl -sSfL "https://raw.githubusercontent.com/calada-cloud/contracts/main/crds/${copy##*/}" -o "$copy"
done
```

The `contract` workflow compares the files every morning and fails when one differs. It does not run on pull requests. To run it now: `gh workflow run contract.yaml`.

## Roadmap

The first version is ready when:

1. Applying a `Postgres` resource gives a reachable database, and `Ready` becomes `True`.
2. Increasing storage or memory does not recreate the database.
3. A backup runs every night, and `status.lastBackupAt` shows it. Done.
4. A resource with `restoreFrom` creates a usable copy and leaves the original unchanged. Done.
5. A deleted database can be recovered during its retention period. Done.
6. An end-to-end test on k3d checks all of the above.

## License

[Apache 2.0](LICENSE)
