use crate::storage::{StorageError, error::io_error};
use std::{
    fs::File,
    os::windows::fs::MetadataExt,
    path::{Path, PathBuf},
};
use windows_permissions::{
    LocalBox, Sid,
    constants::{AceType, SeObjectType, SecurityInformation},
    wrappers,
};

const REPARSE_POINT: u32 = 0x0000_0400;

pub(super) fn component(name: &str) -> Result<(), StorageError> {
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    let is_port_tail = |t: &str| {
        matches!(
            t,
            "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
        )
    };
    let reserved = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || ["COM", "LPT"]
            .iter()
            .any(|p| stem.strip_prefix(p).is_some_and(is_port_tail));
    let invalid_char = |c: char| {
        c.is_control() || matches!(c, '/' | '\\' | ':' | '<' | '>' | '"' | '|' | '?' | '*')
    };
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.ends_with(['.', ' '])
        || name.chars().any(invalid_char)
        || reserved
    {
        return Err(StorageError::UnsafePath {
            reason: "invalid storage path component",
        });
    }
    Ok(())
}

pub(super) fn check_directory_kind(file: &File) -> Result<(), StorageError> {
    let metadata = file
        .metadata()
        .map_err(|e| io_error("inspect directory", PathBuf::new(), e))?;
    if !metadata.is_dir() || metadata.file_attributes() & REPARSE_POINT != 0 {
        return Err(StorageError::UnsafePath {
            reason: "reparse point or non-directory in storage path",
        });
    }
    Ok(())
}

pub(super) fn check_directory(file: &File) -> Result<(), StorageError> {
    check_directory_kind(file)?;
    check_permissions(file)
}

pub(super) fn check_file(file: &File) -> Result<(), StorageError> {
    let metadata = file
        .metadata()
        .map_err(|e| io_error("inspect file", PathBuf::new(), e))?;
    let information = winapi_util::file::information(file)
        .map_err(|e| io_error("inspect file links", PathBuf::new(), e))?;
    if !metadata.is_file()
        || metadata.file_attributes() & REPARSE_POINT != 0
        || information.number_of_links() != 1
    {
        return Err(StorageError::UnsafePath {
            reason: "file is not a private owned regular file with one link",
        });
    }
    check_permissions(file)
}

pub(crate) fn identity(file: &File) -> Result<(u64, u64), StorageError> {
    let information = winapi_util::file::information(file)
        .map_err(|e| io_error("inspect storage identity", PathBuf::new(), e))?;
    Ok((information.volume_serial_number(), information.file_index()))
}

pub(super) fn check_ntfs(path: &Path, file: &File) -> Result<(), StorageError> {
    let path = path.to_str().ok_or(StorageError::UnsafePath {
        reason: "non-UTF-8 data root",
    })?;
    let volume = winsafe::GetVolumePathName(path)
        .map_err(|e| io_error("locate storage volume", path, win_error(e)))?;
    if !matches!(
        winsafe::GetDriveType(Some(&volume)),
        winsafe::co::DRIVE::FIXED | winsafe::co::DRIVE::REMOVABLE
    ) {
        return Err(StorageError::UnsafePath {
            reason: "Windows storage requires a local NTFS volume",
        });
    }
    let mut serial = 0;
    let mut filesystem = String::new();
    winsafe::GetVolumeInformation(
        Some(&volume),
        None,
        Some(&mut serial),
        None,
        None,
        Some(&mut filesystem),
    )
    .map_err(|e| io_error("inspect storage volume", path, win_error(e)))?;
    if filesystem != "NTFS" || identity(file)?.0 != u64::from(serial) {
        return Err(StorageError::UnsafePath {
            reason: "Windows storage requires the checked NTFS volume",
        });
    }
    Ok(())
}

pub(super) fn win_error(error: winsafe::co::ERROR) -> std::io::Error {
    std::io::Error::from_raw_os_error(error.raw() as i32)
}

fn parse_sid(value: &str, op: &'static str) -> Result<LocalBox<Sid>, StorageError> {
    value.parse().map_err(|e| io_error(op, PathBuf::new(), e))
}

fn check_permissions(file: &File) -> Result<(), StorageError> {
    let token = winsafe::HACCESSTOKEN::GetCurrentProcessToken();
    let information = token
        .GetTokenInformation(winsafe::co::TOKEN_INFORMATION_CLASS::User)
        .map_err(|e| io_error("inspect storage user", PathBuf::new(), win_error(e)))?;
    let winsafe::TokenInfo::User(user) = information else {
        return Err(StorageError::UnsafePath {
            reason: "current token has no user identity",
        });
    };
    let user = user.User.Sid().ok_or(StorageError::UnsafePath {
        reason: "current token has no user SID",
    })?;
    let current = parse_sid(&user.to_string(), "decode storage user SID")?;
    let system = parse_sid("S-1-5-18", "decode system SID")?;
    let administrators = parse_sid("S-1-5-32-544", "decode administrator SID")?;
    let trusted = |sid: &Sid| sid == &*current || sid == &*system || sid == &*administrators;
    let descriptor = wrappers::GetSecurityInfo(
        file,
        SeObjectType::SE_FILE_OBJECT,
        SecurityInformation::Owner | SecurityInformation::Dacl,
    )
    .map_err(|e| io_error("inspect storage permissions", PathBuf::new(), e))?;
    if !descriptor.owner().is_some_and(trusted) {
        return Err(StorageError::UnsafePath {
            reason: "storage owner is not the current user or a system administrator",
        });
    }
    let dacl = descriptor.dacl().ok_or(StorageError::UnsafePath {
        reason: "storage has an unrestricted DACL",
    })?;
    // Includes data/child creation, attribute writes, deletion, ACL/owner changes
    // and generic write/all. A deny ACE never makes an unsafe allow acceptable:
    // this conservative check does not try to emulate Windows access evaluation.
    const MUTATION_RIGHTS: u32 = 0x500d_0156;
    for index in 0..dacl.len() {
        let ace = dacl.get_ace(index).ok_or(StorageError::UnsafePath {
            reason: "invalid storage DACL entry",
        })?;
        if ace.flags().bits() & 0x08 != 0 {
            continue; // INHERIT_ONLY does not grant access to this object.
        }
        match ace.ace_type() {
            AceType::ACCESS_DENIED_ACE_TYPE
            | AceType::ACCESS_DENIED_CALLBACK_ACE_TYPE
            | AceType::ACCESS_DENIED_CALLBACK_OBJECT_ACE_TYPE
            | AceType::ACCESS_DENIED_OBJECT_ACE_TYPE => continue,
            AceType::ACCESS_ALLOWED_ACE_TYPE
            | AceType::ACCESS_ALLOWED_CALLBACK_ACE_TYPE
            | AceType::ACCESS_ALLOWED_CALLBACK_OBJECT_ACE_TYPE
            | AceType::ACCESS_ALLOWED_OBJECT_ACE_TYPE => {
                if ace.mask().bits() & MUTATION_RIGHTS != 0 && !ace.sid().is_some_and(trusted) {
                    return Err(StorageError::UnsafePath {
                        reason: "storage is writable by other users",
                    });
                }
            }
            _ => {
                return Err(StorageError::UnsafePath {
                    reason: "unsupported storage DACL entry",
                });
            }
        }
    }
    Ok(())
}
