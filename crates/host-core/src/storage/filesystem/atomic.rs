//! One publication boundary for Unix and Windows metadata replacements.
use super::{Directory, StorageError, component, io_error};
use std::{fs::File, io::Write};

#[derive(Debug)]
pub(crate) enum AtomicWriteError {
    NotPublished(StorageError),
    UncertainSync(StorageError),
}

impl AtomicWriteError {
    pub(crate) fn is_uncertain(&self) -> bool {
        matches!(self, Self::UncertainSync(_))
    }

    pub(crate) fn into_storage_error(self) -> StorageError {
        match self {
            Self::NotPublished(error) | Self::UncertainSync(error) => error,
        }
    }
}

// Only preparation may use implicit conversion. Publication and confirmation
// return StorageError together and are classified at their common boundary.
impl From<StorageError> for AtomicWriteError {
    fn from(error: StorageError) -> Self {
        Self::NotPublished(error)
    }
}

impl Directory {
    pub fn atomic_write(&self, name: &str, bytes: &[u8]) -> Result<(), StorageError> {
        self.atomic_write_classified(name, bytes)
            .map_err(AtomicWriteError::into_storage_error)
    }

    pub(crate) fn atomic_write_classified(
        &self,
        name: &str,
        bytes: &[u8],
    ) -> Result<(), AtomicWriteError> {
        component(name)?;
        self.verify_attached()?;
        let nonce =
            minicore_host_protocol::OperationId::new().map_err(|_| StorageError::UnsafePath {
                reason: "secure temporary filename generation failed",
            })?;
        let temporary = format!(".{name}.{nonce}.tmp");
        let mut file = self.open_file(&temporary, true, true)?;
        let result = (|| {
            file.write_all(bytes).map_err(|e| {
                io_error("write object temporary file", self.path.join(&temporary), e)
            })?;
            file.sync_all().map_err(|e| {
                io_error("sync object temporary file", self.path.join(&temporary), e)
            })?;
            #[cfg(all(test, unix))]
            super::run_hook(&super::METADATA_PUBLISH_HOOK);
            let gate = self.metadata.get(self.path.join(name))?;
            let _publication = gate.write()?;
            self.verify_attached()?;
            if self.contains(name)? {
                self.open_file(name, false, false)?;
            }
            self.publish(&temporary, name, &file, bytes.len() as u64)
                .map_err(AtomicWriteError::UncertainSync)
        })();
        // Never remove or repair the target, even if replacement is uncertain.
        if result.is_err() {
            self.discard_temporary(&temporary);
        }
        result
    }

    fn publish(
        &self,
        temporary: &str,
        name: &str,
        file: &File,
        expected_len: u64,
    ) -> Result<(), StorageError> {
        self.replace(temporary, name)?;
        self.sync_dir()?;
        self.verify_file_identity(name, file)?;
        let len = file
            .metadata()
            .map_err(|e| io_error("inspect published object", self.path.join(name), e))?
            .len();
        if len != expected_len {
            return Err(StorageError::UncertainWrite);
        }
        Ok(())
    }

    /// Flush the directory after publication or a separately verified readback.
    pub(crate) fn sync_dir(&self) -> Result<(), StorageError> {
        self.sync()?;
        self.verify_attached()
    }
}
