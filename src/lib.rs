//! granit turns a `Postgres` resource into a running PostgreSQL database.

use std::time::Duration;

pub mod backup;
pub mod cluster;
pub mod contract;
pub mod controller;
pub mod deletion;
pub mod exporter;
pub mod external;
pub mod identity;
pub mod realm;
pub mod restore;
pub mod status;
pub mod storage;
pub mod usage;

const RESYNC: Duration = Duration::from_secs(300);
const RETRY: Duration = Duration::from_secs(10);
const STORAGE_RETRY: Duration = Duration::from_secs(60);
