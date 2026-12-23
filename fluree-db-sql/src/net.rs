//! Outbound HTTP hardening for the SQL endpoint.
//!
//! A SQL endpoint legitimately lives on loopback or a private network — a
//! `fluree-sql-bridge` or Trino sidecar next to the server is the primary
//! deployment shape — so it goes through the shared guard for registered
//! services ([`fluree_db_iceberg::net::service_client_builder`]): redirects are
//! never followed, and the link-local / cloud-metadata range is refused both up
//! front and at connect time.

use std::time::Duration;

use fluree_db_iceberg::net::{service_client_builder, validate_service_url};

use crate::error::{Result, SqlError};

/// A client that follows no redirects and refuses link-local targets.
pub fn build_client(request_timeout: Duration) -> Result<reqwest::Client> {
    service_client_builder()
        .connect_timeout(Duration::from_secs(30))
        .timeout(request_timeout)
        .build()
        .map_err(|e| SqlError::Http(format!("build HTTP client: {e}")))
}

/// Up-front validation of a configured endpoint: `http`/`https` only, a host
/// present, and not a literal link-local IP (the resolver never sees literals).
pub fn validate_endpoint(raw: &str) -> Result<()> {
    Ok(validate_service_url("endpoint", raw)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_and_private_are_allowed_but_metadata_is_not() {
        validate_endpoint("http://localhost:8080").unwrap();
        validate_endpoint("http://127.0.0.1:8080").unwrap();
        validate_endpoint("http://10.1.2.3:8080/").unwrap();
        validate_endpoint("https://trino.example.com").unwrap();
        assert!(validate_endpoint("http://169.254.169.254/latest").is_err());
        assert!(validate_endpoint("http://[fe80::1]:8080").is_err());
        assert!(validate_endpoint("http://0.0.0.0:8080").is_err());
        assert!(validate_endpoint("file:///etc/passwd").is_err());
        assert!(validate_endpoint("not a url").is_err());
    }
}
