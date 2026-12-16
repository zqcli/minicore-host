use super::*;
use minicore_host_core::acp::AgyQuotaReader;

#[tokio::test]
async fn quota_filters_before_launch_and_redacts_configuration_errors() {
    let root = tempfile::tempdir().unwrap();
    let log = root.path().join("probes");
    let command = write_mock_agy(root.path());
    let target = |profile: &str, env| DriverQuotaTarget {
        agent_name: format!("agent-{profile}"),
        source: AgentSource::External("agy".parse().unwrap()),
        external_agent: Some(
            AgyConfig {
                command: Some(command.display().to_string()),
                profile_dir: Some(root.path().join(profile).display().to_string()),
                env,
                ..Default::default()
            }
            .canonical()
            .unwrap(),
        ),
    };
    let valid = target(
        "other",
        BTreeMap::from([("MOCK_AGY_QUOTA_LOG".into(), log.display().to_string())]),
    );
    let broken = target(
        "broken",
        BTreeMap::from([
            (
                "PRIVATE_KEY_NAME".into(),
                "$MINICORE_QUOTA_UNSET_TEST_913733".into(),
            ),
            ("PRIVATE_LITERAL".into(), "fixture-private-value".into()),
        ]),
    );
    let reader = AgyQuotaReader::new();
    let result = reader
        .query(
            UsageQuotaRequest {
                force: true,
                profile: Some("broken".into()),
            },
            vec![valid, broken.clone()],
        )
        .await
        .unwrap();
    assert!(!log.exists());
    assert_eq!(result.profiles.len(), 1);
    let row = &result.profiles[0];
    assert_eq!(row.profile, "broken");
    assert_eq!(row.agents, ["agent-broken"]);
    assert_eq!(row.status, QuotaStatus::Error);
    assert!(row.message.is_some() && row.groups.is_empty());
    let public = serde_json::to_string(row).unwrap();
    for private in [
        "PRIVATE_KEY_NAME",
        "MINICORE_QUOTA_UNSET_TEST",
        "fixture-private-value",
    ] {
        assert!(!public.contains(private));
    }
    let result = reader
        .query(
            UsageQuotaRequest {
                force: true,
                profile: Some("other".into()),
            },
            vec![broken],
        )
        .await
        .unwrap();
    assert!(result.profiles.is_empty());
}

#[tokio::test]
async fn quota_cache_separates_effective_environment_and_auth_without_exposing_them() {
    let root = tempfile::tempdir().unwrap();
    let command = write_mock_agy(root.path());
    let log = root.path().join("quota-probes");
    let reader = AgyQuotaReader::new();
    let target = |name: &str, fraction: &str, auth: &str| DriverQuotaTarget {
        agent_name: name.into(),
        source: AgentSource::External("agy".parse().unwrap()),
        external_agent: Some(
            AgyConfig {
                command: Some(command.display().to_string()),
                profile_dir: Some("shared profile".into()),
                auth_method: Some(auth.into()),
                env: BTreeMap::from([
                    ("MOCK_AGY_QUOTA_FRACTION".into(), fraction.into()),
                    ("MOCK_AGY_QUOTA_LOG".into(), log.display().to_string()),
                    (
                        "MOCK_PRIVATE_SETTING".into(),
                        "fixture-private-value".into(),
                    ),
                ]),
                ..AgyConfig::default()
            }
            .canonical()
            .unwrap(),
        ),
    };
    let first = target("first", "0.2", "oauth-personal");
    let second = target("second", "0.8", "oauth-personal");
    let query = || UsageQuotaRequest::default();
    let result = reader
        .query(query(), vec![first.clone(), second.clone()])
        .await
        .unwrap();
    assert_eq!(result.profiles.len(), 2);
    for (name, expected) in [("first", 20.0), ("second", 80.0)] {
        let row = result
            .profiles
            .iter()
            .find(|row| row.agents == [name])
            .unwrap();
        assert_eq!(row.status, QuotaStatus::Ok);
        assert_eq!(row.groups[0].buckets[0].remaining_pct, expected);
    }

    let mut same = first.clone();
    same.agent_name = "same".into();
    let cached = reader
        .query(query(), vec![first.clone(), same, second])
        .await
        .unwrap();
    assert_eq!(cached.profiles.len(), 2);
    assert!(
        cached
            .profiles
            .iter()
            .any(|row| row.agents == ["first", "same"])
    );
    assert_eq!(fs::read_to_string(&log).unwrap().lines().count(), 2);

    let changed = reader
        .query(query(), vec![target("first", "0.4", "oauth-personal")])
        .await
        .unwrap();
    assert_eq!(changed.profiles[0].groups[0].buckets[0].remaining_pct, 40.0);
    let mixed = reader
        .query(
            query(),
            vec![first.clone(), target("api", "0.2", "gemini-api-key")],
        )
        .await
        .unwrap();
    assert_eq!(mixed.profiles.len(), 2);
    assert_eq!(
        mixed
            .profiles
            .iter()
            .find(|row| row.agents == ["api"])
            .unwrap()
            .status,
        QuotaStatus::Unavailable,
    );
    assert_eq!(fs::read_to_string(&log).unwrap().lines().count(), 3);

    let mut other = target("other", "0.2", "oauth-personal");
    let mut options = serde_json::to_value(&other.external_agent).unwrap();
    options["app_data_dir"] = "other-app".into();
    other.external_agent = Some(ExternalAgentConfig::from_json_value(options).unwrap());
    let result = reader.query(query(), vec![first, other]).await.unwrap();
    assert_eq!(result.profiles.len(), 2);
    let probes = fs::read_to_string(&log).unwrap();
    let gemini = std::env::current_dir()
        .unwrap()
        .join("shared profile")
        .join("gemini");
    assert_eq!(probes.lines().count(), 4);
    for (line, app) in probes.lines().rev().zip(["other-app", "antigravity-cli"]) {
        assert_eq!(
            serde_json::from_str::<Value>(line).unwrap(),
            serde_json::json!(["--gemini_dir", gemini, "--app_data_dir", app])
        );
    }
    let public = serde_json::to_string(&mixed).unwrap();
    assert!(!public.contains("MOCK_PRIVATE_SETTING"));
    assert!(!public.contains("fixture-private-value"));
}
