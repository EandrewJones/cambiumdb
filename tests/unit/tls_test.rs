/// Verify the rustls crypto provider is available — this panicked in production
/// when the provider wasn't installed before TLS connections were attempted.
#[test]
fn rustls_crypto_provider_installs_successfully() {
    // This will panic if aws-lc-rs is not linked or the feature is missing.
    let result = rustls::crypto::aws_lc_rs::default_provider().install_default();
    // install_default returns Err if already installed (e.g. another test ran first),
    // which is fine — we just need it to not panic.
    let _ = result;
}

/// Verify the redis crate can parse a rediss:// (TLS) URL.
/// This catches missing TLS feature flags at compile time — if tls-rustls
/// is not enabled, redis::Client::open will fail on rediss:// URLs.
#[test]
fn redis_accepts_tls_url() {
    let client = redis::Client::open("rediss://dummy:6380");
    assert!(client.is_ok(), "redis crate must support rediss:// URLs");
}
