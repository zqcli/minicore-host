mod common;
mod os_pipe;
mod wss_common;

use common::*;
use minicore_host_core::UsageQueryRequest;
use minicore_host_runtime::model::Usage;
use minicore_host_transport::HostClient;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recorded_usage_is_identical_over_embedded_stdio_and_wss() {
    let (host, resources) = fixture();
    *resources.model.usage.lock().unwrap() = Some(
        Usage::from_optional(None, None, None)
            .with_cache_read_tokens(Some(40))
            .with_provider_total_tokens(Some(125)),
    );
    let local = HostClient::in_process(host.clone()).unwrap();
    let session = create(&local).await;
    session
        .send(input("record usage via the actual Runtime"), options(5_000))
        .await
        .unwrap();
    let turn = running(&session).await;
    resources.model.finish.add_permits(1);
    session.wait_turn(turn, options(5_000)).await.unwrap();

    let (stdio_client, stdio_server) = stdio(host.clone()).await;
    let wss_server = wss_common::Server::start(host).await;
    let wss_client = wss_server.client(wss_common::FIRST).await.unwrap();
    let request = UsageQueryRequest::default();
    let expected = local
        .usage_query(request.clone(), options(5_000))
        .await
        .unwrap();
    assert_eq!(expected.tokens.total, Some(125));
    assert_eq!(expected.tokens.cache_read, Some(40));
    assert_eq!(expected.tokens.cache_hit_pct, None);
    assert_eq!(expected.requests_total, 1);
    for client in [&stdio_client, &wss_client] {
        let result = client
            .usage_query(request.clone(), options(5_000))
            .await
            .unwrap();
        assert_eq!(value(&result.tokens), value(&expected.tokens));
        assert_eq!(result.requests_total, expected.requests_total);
        assert_eq!(value(&result.by_model), value(&expected.by_model));
    }
    wss_client.close();
    stdio_client.close();
    stdio_server.await.unwrap().unwrap();
}
