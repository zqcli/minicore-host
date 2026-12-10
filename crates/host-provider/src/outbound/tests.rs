use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};

use super::tls::NoProxyMatcher;
use super::*;

#[test]
fn no_proxy_matches_domains_ips_cidrs_and_ports() {
    let matcher = NoProxyMatcher::parse(
        "127.0.0.1, [::1]:8443, 10.0.0.0/8, .internal.corp, gateway.local:9000",
    );
    assert!(matcher.matches("127.0.0.1", 443));
    assert!(matcher.matches("::1", 8443));
    assert!(!matcher.matches("::1", 443));
    assert!(matcher.matches("10.24.3.9", 443));
    assert!(!matcher.matches("11.0.0.1", 443));
    assert!(matcher.matches("internal.corp", 443));
    assert!(matcher.matches("api.internal.corp", 443));
    assert!(!matcher.matches("notinternal.corp", 443));
    assert!(matcher.matches("gateway.local", 9000));
    assert!(!matcher.matches("gateway.local", 443));
}

#[test]
fn proxy_validation_accepts_supported_schemes_and_rejects_bad_urls() {
    for valid in [
        "http://127.0.0.1:8080",
        "https://user:p%40ss@proxy.example.com:8443",
        "socks5://127.0.0.1:1080",
        "socks5h://alice:secret@127.0.0.1:1080",
    ] {
        let cfg = OutboundConfig {
            proxy: Some(valid.to_owned()),
            ..OutboundConfig::default()
        };
        assert!(
            OutboundTransport::new(cfg).is_ok(),
            "expected valid: {valid}"
        );
    }
    for invalid in [
        "",
        "ftp://127.0.0.1:21",
        "socks4://127.0.0.1:1080",
        "socks5://:passonly@127.0.0.1:1080",
        "http://127.0.0.1:8080/custom/path",
        "http://127.0.0.1:8080?token=super-secret-proxy-cred",
    ] {
        let err = validate_proxy_url(invalid).unwrap_err();
        assert_eq!(
            err,
            ProviderConfigError::InvalidProxy,
            "expected invalid: {invalid}"
        );
        assert!(!err.to_string().contains("passonly"));
        assert!(!err.to_string().contains("super-secret-proxy-cred"));
    }
}

#[test]
fn shared_root_store_loader_loads_default_and_custom_ca_pem_files() {
    let default_store = load_rustls_root_store(None).unwrap();
    assert!(!default_store.is_empty());

    let dir = tempfile::tempdir().unwrap();
    let empty_path = dir.path().join("empty.pem");
    std::fs::write(&empty_path, b"").unwrap();
    assert_eq!(
        load_rustls_root_store(Some(&empty_path)).unwrap_err(),
        ProviderConfigError::InvalidCaCertificate
    );
    assert_eq!(
        load_rustls_root_store(Some(&dir.path().join("missing.pem"))).unwrap_err(),
        ProviderConfigError::InvalidCaCertificate
    );

    let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let pem = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        BASE64.encode(generated.cert.der().as_ref())
    );
    let pem_path = dir.path().join("custom-ca.pem");
    std::fs::write(&pem_path, pem.as_bytes()).unwrap();
    let custom_store = load_rustls_root_store(Some(&pem_path)).unwrap();
    assert!(custom_store.len() >= default_store.len());
}
