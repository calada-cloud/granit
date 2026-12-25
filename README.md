# granit

The PostgreSQL service of [Calada](https://github.com/calada-cloud), the open source internal cloud.

granit is a Kubernetes operator written in Rust with [kube-rs](https://kube.rs). It turns a `Postgres` resource into a running database, using [CloudNativePG](https://cloudnative-pg.io).

> **Status: early skeleton. Databases are not backed up yet: do not store important data.**

## Features

| Feature | Status |
|---|---|
| Create a PostgreSQL 17 or 18 database | Available |
| Change CPU, memory, storage or the number of copies | Available |
| Keep the data when the `Postgres` resource is deleted | Available |
| Report the CPU, memory and storage really used | Available |
| Nightly backups | Planned |
| Restore into a new database, without touching the original | Planned |
| Recover a deleted database for 7 days, then erase it | Planned |
| Access by identity, without shared passwords | Planned |
| Major version upgrades | Not supported yet |

## How it works

```
Postgres resource ──▶ granit ──▶ CloudNativePG Cluster ──▶ PostgreSQL
        ▲                │
        └──── status ────┘
```

granit compares what was requested with what exists, then closes the gap. It has two limits by design:

- **Quotas** belong to the `api` service.
- **The `Postgres` resource** is defined in the `contracts` repository. [`contract/postgres.yaml`](contract/postgres.yaml) is a copy.

## Quick start

You need Docker, k3d and kubectl.

```sh
k3d cluster create granit --image rancher/k3s:v1.36.8-k3s1
./tests/e2e.sh
```

The script installs CloudNativePG and granit, creates the `boutique-db` database in the `boutique` namespace and runs a query against it.

Until access by identity exists, the password is in the `<name>-app` secret:

```sh
kubectl -n boutique get secret boutique-db-app -o 'jsonpath={.data.password}' | base64 -d
```

To remove everything:

```sh
k3d cluster delete granit
```

## Status conditions

| Condition | Meaning |
|---|---|
| `Ready` | `True` when the database is running with all its copies. Its `observedGeneration` is the last request CloudNativePG has handled. |
| `Accepted` | `True` when the last request was applied. Otherwise, the message says why. |
| `BackedUp` | `False` until backups exist. Present when backups are enabled. |
| `AccessGranted` | `False` until access rules take effect. Present when `spec.access` is not empty. |

granit refuses restores and major version upgrades for now, and reports it in `Accepted`.

## Usage

`status.usage` is what the database really uses, added up over all its copies. granit measures it every 5 minutes at most, while the database is running.

| Field | Where it comes from |
|---|---|
| `cpu`, `memory` | The metrics API of Kubernetes (`metrics.k8s.io`), served by metrics-server. |
| `storage` | The CloudNativePG exporter of each copy, on port 9187: the size of the databases plus the write-ahead log. Logs and temporary files are not counted. |
| `measuredAt` | The time of the oldest measure in the total. |

The first measure waits up to 90 seconds for all the values. After that, a value that could not be measured for every copy is left out. When nothing can be measured, the last usage stays, with its date. A network policy that isolates the databases must let granit reach port 9187.

## Deleting a database

Deleting a `Postgres` resource does not delete its data: the CloudNativePG `Cluster` keeps running. To get the database back, create the resource again with the same name and version.

`spec.deletion.retainDays` has no effect yet. To erase the data for good, delete the `Postgres` resource first, then its cluster:

```sh
kubectl -n <namespace> delete postgres <name>
kubectl -n <namespace> delete clusters.postgresql.cnpg.io <name>
```

> **The second command permanently deletes the data.**

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

`./tests/api.sh` runs granit against the Kubernetes API without starting a database. It needs kubectl, Python 3 and a throwaway cluster that has the CloudNativePG CRDs but neither its operator nor granit running.

## Roadmap

The first version is ready when:

1. Applying a `Postgres` resource gives a reachable database, and `Ready` becomes `True`.
2. Increasing storage or memory does not recreate the database.
3. A backup runs every night, and `status.lastBackupAt` shows it.
4. A resource with `restoreFrom` creates a usable copy and leaves the original unchanged.
5. A deleted database can be recovered during its retention period.
6. An end-to-end test on k3d checks all of the above.

Access by FerrisKey identity comes next. It needs a PostgreSQL module that validates OAuth tokens, which will start as a separate prototype.

## License

[Apache 2.0](LICENSE)
