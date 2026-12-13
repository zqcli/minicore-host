use super::*;

fn registry() -> Arc<ConnectionRegistry> {
    ConnectionRegistry::new(HostId::new().unwrap(), HostIncarnation::new().unwrap())
}

const FIRST: &str = "fixture-first-network-access-key";
const SECOND: &str = "fixture-second-network-access-key";

#[test]
fn disabled_or_invalid_configuration_never_authenticates_and_secrets_are_redacted() {
    let registry = registry();
    assert!(registry.require_network_enabled().is_err());
    assert!(registry.connect_network("").is_err());
    for invalid in ["", " \t\n"] {
        assert!(
            registry
                .publish_network(Some(invalid.into()), || Ok(()))
                .is_err()
        );
    }
    let key = caller::AccessKey::new(FIRST.into()).unwrap();
    assert_eq!(format!("{key:?}"), "AccessKey([REDACTED])");
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    assert!(registry.connect_network("").is_err());
    assert!(registry.connect_network(SECOND).is_err());
    let operator = registry.connect_network(FIRST).unwrap();
    assert!(operator.initial_info().can_operate);
}

#[test]
fn publication_failure_and_same_key_preserve_original_connections() {
    let registry = registry();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let operator = registry.connect_network(FIRST).unwrap();
    let before = registry.snapshot(&operator.caller()).unwrap();
    let failure = Fault::new(
        FaultKind::HostMethodUnavailable,
        "fixture candidate cannot be published",
    );
    assert_eq!(
        registry.publish_network(Some(SECOND.into()), || Err::<(), _>(failure.clone())),
        Err(failure)
    );
    assert!(registry.connect_network(SECOND).is_err());
    assert_eq!(
        registry.publish_network(Some(FIRST.into()), || Ok(42)),
        Ok(42)
    );
    assert_eq!(registry.snapshot(&operator.caller()).unwrap(), before);
    assert!(registry.accept(&operator.caller(), || Ok(())).is_ok());
    assert!(
        !registry
            .connect_network(FIRST)
            .unwrap()
            .initial_info()
            .can_operate
    );
}

#[tokio::test]
async fn successful_key_commit_invalidates_network_only_before_returning() {
    let registry = registry();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let operator = registry.connect_network(FIRST).unwrap();
    let observer = registry.connect_network(FIRST).unwrap();
    let local = registry.connect().unwrap();
    let revocation = operator.closed();
    let mut published = false;
    registry
        .publish_network(Some(SECOND.into()), || {
            published = true;
            Ok(())
        })
        .unwrap();
    assert!(published);
    revocation.await;
    for caller in [operator.caller(), observer.caller()] {
        assert_eq!(
            registry.read(&caller, || Ok(())).unwrap_err().kind(),
            Some(FaultKind::HostAccessInvalid)
        );
    }
    let control = registry.snapshot(&local.caller()).unwrap();
    assert!(!control.occupied);
    assert_eq!(control.revision, 2);
    let replacement = registry.connect_network(SECOND).unwrap();
    assert!(replacement.initial_info().can_operate);
    operator.close();
    observer.close();
    assert_eq!(
        registry.snapshot(&replacement.caller()).unwrap().revision,
        3
    );
    assert_eq!(
        registry
            .accept(&local.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );
}

#[test]
fn local_operator_survives_network_key_rotation() {
    let registry = registry();
    let local = registry.connect().unwrap();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let _network = registry.connect_network(FIRST).unwrap();
    registry
        .publish_network(Some(SECOND.into()), || Ok(()))
        .unwrap();
    assert_eq!(registry.snapshot(&local.caller()).unwrap().revision, 1);
    assert!(registry.accept(&local.caller(), || Ok(())).is_ok());
    assert!(
        !registry
            .connect_network(SECOND)
            .unwrap()
            .initial_info()
            .can_operate
    );
}

#[test]
fn acceptance_and_key_commit_have_one_linearization_boundary() {
    let registry = registry();
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    let network = registry.connect_network(FIRST).unwrap();
    let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let caller = network.caller();
    let accepting_registry = registry.clone();
    let accepted = std::thread::spawn(move || {
        accepting_registry.accept(&caller, || {
            accepted_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
            Ok("owner accepted before publication")
        })
    });
    accepted_rx.recv().unwrap();
    let publishing_registry = registry.clone();
    let (commit_tx, commit_rx) = std::sync::mpsc::channel();
    let publishing = std::thread::spawn(move || {
        publishing_registry
            .publish_network(Some(SECOND.into()), || {
                commit_tx.send(()).unwrap();
                Ok(())
            })
            .unwrap();
    });
    assert!(commit_rx.try_recv().is_err());
    finish_tx.send(()).unwrap();
    assert_eq!(
        accepted.join().unwrap().unwrap(),
        "owner accepted before publication"
    );
    publishing.join().unwrap();
    commit_rx.recv().unwrap();
    assert_eq!(
        registry
            .accept(&network.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
}

#[test]
fn local_operator_handoff_reclaim_and_override_survive_config_reload() {
    let registry = registry();
    let local = registry.connect().unwrap();
    assert!(local.initial_info().can_operate);
    assert_eq!(
        registry.network_status(),
        NetworkStatus {
            connections: 0,
            operator_is_network: false,
        }
    );

    // Set embedded runtime override key and release local operator.
    registry.set_network_override(Some(FIRST.into())).unwrap();
    registry.release_operator(&local.caller()).unwrap();
    assert_eq!(
        registry
            .accept(&local.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );

    // Remote client connects and receives operator control.
    let remote = registry.connect_network(FIRST).unwrap();
    assert!(remote.initial_info().can_operate);
    assert_eq!(
        registry.network_status(),
        NetworkStatus {
            connections: 1,
            operator_is_network: true,
        }
    );

    // A config reload publishing `None` keeps the runtime override active.
    registry.publish_network(None, || Ok(())).unwrap();
    assert!(registry.accept(&remote.caller(), || Ok(())).is_ok());

    // Local cannot reclaim while remote still holds operator.
    assert_eq!(
        registry
            .reclaim_operator(&local.caller())
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessReadOnly)
    );
    // Network connection cannot call release_operator.
    assert_eq!(
        registry
            .release_operator(&remote.caller())
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );

    // Reloading the same key keeps the client; clearing the override still
    // kicks the remote operator before the terminal reclaims control.
    registry
        .publish_network(Some(FIRST.into()), || Ok(()))
        .unwrap();
    assert!(registry.accept(&remote.caller(), || Ok(())).is_ok());
    registry.set_network_override(None).unwrap();
    assert_eq!(
        registry.network_status(),
        NetworkStatus {
            connections: 0,
            operator_is_network: false,
        }
    );
    assert_eq!(
        registry
            .read(&remote.caller(), || Ok(()))
            .unwrap_err()
            .kind(),
        Some(FaultKind::HostAccessInvalid)
    );
    registry.reclaim_operator(&local.caller()).unwrap();
    assert!(registry.accept(&local.caller(), || Ok(())).is_ok());
}
