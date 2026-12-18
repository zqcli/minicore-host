#[tokio::test]
async fn core_only_assembly_preserves_native_prompts_and_tools() {
    use minicore_host_core::{Host, HostConfig, HostPrompts, config::default_host_prompt};
    use minicore_host_protocol::*;
    let root = tempfile::tempdir().unwrap();
    let names = ["agent", "apply_patch", "bash", "edit", "read", "write"];
    let config = HostConfig {
        tools: names
            .iter()
            .map(|name| ToolBinding {
                name: (*name).into(),
            })
            .collect(),
        prompts: HostPrompts {
            host: default_host_prompt().into(),
            ..Default::default()
        },
        ..HostConfig::default()
    };
    let host = Host::open_configured(root.path(), config, |cfg| async move {
        let prepared = minicore_host::default_host_builder()?.prepare(cfg).await?;
        let prompts = &prepared.config().prompts;
        assert!(!prompts.host.is_empty());
        assert_eq!(prompts.host, default_host_prompt());
        assert!(!prompts.effective_subagent().is_empty());
        assert!(!prompts.effective_compaction().is_empty());
        assert!(!prompts.effective_compaction_continuation().is_empty());
        Ok(prepared)
    })
    .await
    .unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let extensions = host.extensions(&caller).unwrap();
    assert!(
        extensions
            .packages
            .iter()
            .all(|p| p.external_agent.is_none())
    );
    assert!(extensions.packages.is_empty());
    let tools = host.tool_list(&caller).unwrap();
    assert_eq!(
        tools
            .iter()
            .map(|tool| tool.name().as_str())
            .collect::<Vec<_>>(),
        names
    );
}
