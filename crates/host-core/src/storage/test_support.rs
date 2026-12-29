//! Real storage owners and platform permission and link fixtures.

#[cfg(unix)]
pub(crate) fn set_mode(path: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[cfg(windows)]
pub(crate) fn set_mode(path: &std::path::Path, mode: u32) {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_permissions::{
        LocalBox, SecurityDescriptor,
        constants::{SeObjectType, SecurityInformation},
        wrappers,
    };
    let token = winsafe::HACCESSTOKEN::GetCurrentProcessToken();
    let information = token
        .GetTokenInformation(winsafe::co::TOKEN_INFORMATION_CLASS::User)
        .unwrap();
    let winsafe::TokenInfo::User(user) = information else {
        panic!("missing token user")
    };
    let sid = user.User.Sid().unwrap();
    let foreign = if mode & 0o022 != 0 {
        "(A;OICI;FA;;;WD)"
    } else {
        ""
    };
    let descriptor: LocalBox<SecurityDescriptor> =
        format!("D:P(A;OICI;FA;;;{sid})(A;OICI;FA;;;SY)(A;OICI;FA;;;BA){foreign}")
            .parse()
            .unwrap();
    let mut file = std::fs::OpenOptions::new()
        .access_mode(0x0006_0000) // READ_CONTROL | WRITE_DAC
        .custom_flags(0x0220_0000) // BACKUP_SEMANTICS | OPEN_REPARSE_POINT
        .open(path)
        .unwrap();
    wrappers::SetSecurityInfo(
        &mut file,
        SeObjectType::SE_FILE_OBJECT,
        SecurityInformation::Dacl | SecurityInformation::ProtectedDacl,
        None,
        None,
        descriptor.dacl(),
        None,
    )
    .unwrap();
}

#[cfg(unix)]
pub(crate) fn symlink(target: &std::path::Path, link: &std::path::Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(windows)]
pub(crate) fn symlink(target: &std::path::Path, link: &std::path::Path) -> std::io::Result<()> {
    if target.is_dir() {
        std::os::windows::fs::symlink_dir(target, link)
    } else {
        std::os::windows::fs::symlink_file(target, link)
    }
}

/// Prepare the owners and record without publishing the Session.
// Included via `#[path]` by `tests/suite/storage.rs`, which only uses `set_mode`/`symlink`.
#[allow(dead_code)]
pub(super) fn persistent_session() -> (
    tempfile::TempDir,
    super::HostStore,
    super::SessionStore,
    super::SessionRecord,
) {
    use super::*;
    use minicore_host_protocol::*;
    let temp = tempfile::tempdir().unwrap();
    let root = DataRoot::acquire(temp.path().join("host")).unwrap();
    let host = root.host(HostId::new().unwrap());
    host.save_host(&HostRecord::new(
        host.id().clone(),
        serde_json::json!({}),
        1,
    ))
    .unwrap();
    let agent = host.agent(AgentId::new().unwrap(), StorageMode::Persistent);
    agent
        .save(&AgentRecord::new(
            agent.id().clone(),
            host.id().clone(),
            AgentData {
                configuration: crate::storage::AgentConfiguration::Inline {
                    name: "test".into(),
                    config: AgentConfig::default(),
                },
                mode: StorageMode::Persistent,
                config_revision: 1,
            },
        ))
        .unwrap();
    let session = host.session(SessionId::new().unwrap(), StorageMode::Persistent);
    let record = SessionRecord::new(
        session.id().clone(),
        agent.id().clone(),
        SessionData {
            origin: SessionOrigin::User {},
            created_by_session_id: None,
            tree_parent: None,
            forked_from: None,
            inherited_history_len: 0,
            created_at: minicore_host_protocol::Timestamp::now(),
            last_activity_at: minicore_host_protocol::Timestamp::now(),
            title: None,
            first_user_preview: None,
            last_outcome: None,
            mode: StorageMode::Persistent,
            agent_config_revision: 1,
            config_revision: 1,
            effective_config: SessionConfig::default(),
            prompt_inheritance: Default::default(),
            parent: None,
            binding_revision: 0,
            external_continuity: ExternalContinuity::None {},
            closed: None,
            external_context: None,
        },
    );
    (temp, host, session, record)
}
