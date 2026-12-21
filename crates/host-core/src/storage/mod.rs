//! Owner-scoped MiniCore persistence. This crate does not schedule or recover work.
//!
//! Disk operations are synchronous: call them outside every business-state lock,
//! on a blocking worker owned by the accepted save operation. Keep storage handles
//! alive until that worker has completed. They retain the exclusive root lock.

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
compile_error!(
    "MiniCore Host storage requires Linux, macOS or Windows NTFS primitives; no weaker lock/path fallback is provided"
);

mod compaction;
mod error;
mod file_handle;
#[cfg(unix)]
mod filesystem;
#[cfg(windows)]
#[path = "filesystem_windows.rs"]
mod filesystem;
mod journal;
mod objects;
mod records;
pub(crate) mod strict_json;
#[doc(hidden)]
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
mod tree;
mod tree_index;

pub use compaction::*;
pub use error::*;
pub(crate) use filesystem::AtomicWriteError;
pub use journal::*;
pub use objects::*;
pub use records::*;
pub use tree::*;
pub use tree_index::*;

/// Host and Agent identity schema. See [`SESSION_SCHEMA_VERSION`] for Session metadata.
/// Open a stable Host identity while retaining its exclusive root guard.
///
/// ```no_run
/// use minicore_host_protocol::HostId;
/// use minicore_host_core::storage::{DataRoot, HostRecord};
/// # fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let root = DataRoot::acquire("./host-data")?;
/// let existing = root.load_host::<serde_json::Value>()?;
/// let record = match existing {
///     Some(record) => record,
///     None => HostRecord::new(HostId::new()?, serde_json::json!({}), 0),
/// };
/// let host = root.host(record.id.clone());
/// host.save_host(&record)?;
/// // The Host initializes only its direct Agents through their owners.
/// # Ok(())
/// # }
/// ```
pub const STORAGE_SCHEMA_VERSION: u32 = SCHEMA_VERSION;

#[cfg(test)]
mod lease_tests;
#[cfg(test)]
mod test_support;
