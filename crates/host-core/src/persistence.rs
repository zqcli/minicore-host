//! Storage calls run outside owner and connection locks. The narrow helpers do
//! not publish business state or interpret a successful read as a confirmed save.
use crate::storage::{AtomicWriteError, StorageError};
use minicore_host_protocol::{Fault, FaultKind};

pub(crate) async fn disk<T: Send + 'static>(
    kind: FaultKind,
    action: impl FnOnce() -> Result<T, StorageError> + Send + 'static,
) -> Result<T, Fault> {
    tokio::task::spawn_blocking(action)
        .await
        .map_err(|_| Fault::new(kind, "storage worker did not return a confirmed result"))?
        .map_err(|error| Fault::new(kind, error.to_string()))
}

#[derive(Debug)]
pub(crate) enum DiskWriteError {
    NotPublished(Fault),
    UncertainSync(Fault),
}

pub(crate) async fn disk_write<T, F>(kind: FaultKind, f: F) -> Result<T, DiskWriteError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, AtomicWriteError> + Send + 'static,
{
    // A lost worker result cannot establish how far publication progressed.
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| {
            DiskWriteError::UncertainSync(Fault::new(
                kind,
                "storage worker did not return a confirmed result",
            ))
        })?
        .map_err(|error| {
            let uncertain = error.is_uncertain();
            let fault = Fault::new(kind, error.into_storage_error().to_string());
            if uncertain {
                DiskWriteError::UncertainSync(fault)
            } else {
                DiskWriteError::NotPublished(fault)
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disk_write_preserves_worker_classification_for_the_same_storage_error() {
        let kind = FaultKind::SessionHistoryWriteFailed;
        assert_eq!(disk_write(kind, || Ok(42)).await.unwrap(), 42);
        let before = disk_write::<(), _>(kind, || {
            Err(AtomicWriteError::NotPublished(StorageError::UncertainWrite))
        })
        .await;
        assert!(matches!(
            before,
            Err(DiskWriteError::NotPublished(fault)) if fault.kind() == Some(kind)
        ));
        let after = disk_write::<(), _>(kind, || {
            Err(AtomicWriteError::UncertainSync(
                StorageError::UncertainWrite,
            ))
        })
        .await;
        assert!(matches!(
            after,
            Err(DiskWriteError::UncertainSync(fault)) if fault.kind() == Some(kind)
        ));
    }

    #[tokio::test]
    async fn lost_write_result_is_always_uncertain() {
        let kind = FaultKind::SessionHistoryWriteFailed;
        let result = disk_write::<(), _>(kind, || panic!("lost write result")).await;
        assert!(matches!(
            result,
            Err(DiskWriteError::UncertainSync(fault)) if fault.kind() == Some(kind)
        ));
    }
}
