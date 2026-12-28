//! A Microsoft Entra service principal that signs in with a certificate.
//!
//! Many tenants refuse client secrets for workload identities and register a
//! certificate instead. Signing in with one is the client-credentials grant
//! with a signed client assertion in place of the secret (RFC 7523, Microsoft's
//! "certificate credentials"): a short-lived JWT, signed with the
//! certificate's private key and naming the certificate by its SHA-256
//! thumbprint, exchanged at the tenant's token endpoint for a storage token.
//! `object_store` has no such credential, so the store is handed this one.
//!
//! The certificate arrives as PEM text holding the private key (PKCS#8 or
//! PKCS#1, unencrypted, RSA of 2048 bits or more) and the certificate the app
//! registration holds, as `az ad sp create-for-rbac --create-cert`, Key
//! Vault's PEM download and `openssl pkcs12 -nodes` all write it. A bundle may
//! carry its issuers too: the certificate is the one whose public key is the
//! private key's. Parsing it never quotes the text into an error.
//!
//! [`check_client_certificate_pem`] runs the same reading without a network,
//! for a caller to refuse a certificate when it is given rather than at its
//! first sign-in.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine as _;
use delta_kernel::object_store::{
    self as object_store, azure::AzureCredential, CredentialProvider,
};
use sha2::{Digest, Sha256};

use crate::error::{DeltaError, Result};

/// Where a public-cloud tenant issues tokens.
const AUTHORITY: &str = "https://login.microsoftonline.com";
/// Every Azure Storage endpoint, OneLake's included, takes this audience.
const STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
const ASSERTION_TYPE: &str = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
/// Backdated so a host clock slightly ahead of Entra's is not refused.
const CLOCK_SKEW_SECS: u64 = 60;
/// Entra accepts an assertion for at most ten minutes; one is made per sign-in.
const ASSERTION_LIFETIME_SECS: u64 = 600;
/// Renewed this long before it expires, so no request carries a dying token.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);
const TOKEN_TIMEOUT: Duration = Duration::from_secs(30);

/// The private key and the thumbprint of the certificate it belongs to.
pub(crate) struct SigningCertificate {
    key: jsonwebtoken::EncodingKey,
    /// Base64url SHA-256 of the certificate's DER: the assertion's `x5t#S256`.
    thumbprint: String,
}

/// Redacting: the key never prints.
impl std::fmt::Debug for SigningCertificate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigningCertificate")
            .field("thumbprint", &self.thumbprint)
            .finish_non_exhaustive()
    }
}

impl SigningCertificate {
    pub(crate) fn from_pem(text: &str) -> Result<Self> {
        let invalid = |what: &str| DeltaError::Config(format!("Azure client certificate: {what}"));
        let not_pem = || invalid("is not PEM text (expected a private key and a certificate)");
        let not_rsa = || invalid("the private key is not an RSA key");
        let encrypted = || {
            invalid(
                "the private key is encrypted; export it without a password \
                 (openssl pkcs12 -in cert.pfx -nodes -clcerts)",
            )
        };
        let blocks = pem::parse_many(text).map_err(|_| not_pem())?;
        if blocks.is_empty() {
            return Err(not_pem());
        }
        let key = blocks
            .iter()
            .find(|b| b.tag().ends_with("PRIVATE KEY"))
            .ok_or_else(|| invalid("holds no private key; include the key with the certificate"))?;
        // The legacy OpenSSL form encrypts under the plain tag and says so in
        // a header.
        if key
            .headers()
            .get("Proc-Type")
            .is_some_and(|t| t.contains("ENCRYPTED"))
        {
            return Err(encrypted());
        }
        let pair = match key.tag() {
            "PRIVATE KEY" => ring::signature::RsaKeyPair::from_pkcs8(key.contents()),
            "RSA PRIVATE KEY" => ring::signature::RsaKeyPair::from_der(key.contents()),
            "ENCRYPTED PRIVATE KEY" => return Err(encrypted()),
            _ => return Err(not_rsa()),
        }
        .map_err(|rejected| match rejected.to_string().as_str() {
            "TooSmall" => invalid(
                "the RSA key is shorter than 2048 bits, which cannot sign an assertion; \
                 register a certificate with a longer key",
            ),
            "TooLarge" => invalid("the RSA key is longer than 8192 bits, which cannot sign"),
            _ => not_rsa(),
        })?;
        let mut certificates = blocks
            .iter()
            .filter(|b| b.tag() == "CERTIFICATE")
            .peekable();
        if certificates.peek().is_none() {
            return Err(invalid(
                "holds no CERTIFICATE block; include the certificate with the key",
            ));
        }
        let certificate = certificates
            .find(|c| holds_public_key(c.contents(), pair.public().as_ref()))
            .ok_or_else(|| {
                invalid(
                    "none of its certificates is the private key's; include the certificate \
                     issued for this key (openssl pkcs12 -clcerts writes only that one)",
                )
            })?;
        let key = jsonwebtoken::EncodingKey::from_rsa_pem(pem::encode(key).as_bytes())
            .map_err(|_| not_rsa())?;
        let thumbprint = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(certificate.contents()));
        let signer = Self { key, thumbprint };
        // Whatever the signer refuses, refused now rather than at a sign-in.
        signer.sign(&serde_json::json!({}))?;
        Ok(signer)
    }

    fn sign(&self, claims: &impl serde::Serialize) -> Result<String> {
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::PS256);
        header.typ = Some("JWT".to_string());
        header.x5t_s256 = Some(self.thumbprint.clone());
        jsonwebtoken::encode(&header, claims, &self.key).map_err(|_| {
            DeltaError::Config("Azure client certificate: the assertion could not be signed".into())
        })
    }
}

/// Whether the certificate `der` holds `public_key` (a DER `RSAPublicKey`) as
/// its subject's key: the `subjectPublicKey` BIT STRING, byte for byte. DER
/// has one encoding of a key, and only the subject's key is held whole.
fn holds_public_key(der: &[u8], public_key: &[u8]) -> bool {
    let content = public_key.len() + 1;
    let mut field = vec![0x03];
    if content < 0x80 {
        field.push(content as u8);
    } else {
        let length = content.to_be_bytes();
        let length = &length[length.iter().take_while(|b| **b == 0).count()..];
        field.push(0x80 | length.len() as u8);
        field.extend_from_slice(length);
    }
    field.push(0);
    field.extend_from_slice(public_key);
    der.windows(field.len()).any(|w| w == field.as_slice())
}

/// Read `text` as an Entra client certificate, as a sign-in would, without
/// signing in: PEM holding an unencrypted RSA private key of 2048 bits or
/// more and the certificate issued for it. For a caller taking the PEM from a
/// user, to refuse it when it is given.
pub fn check_client_certificate_pem(text: &str) -> Result<()> {
    SigningCertificate::from_pem(text).map(drop)
}

#[derive(serde::Serialize)]
struct Claims<'a> {
    aud: &'a str,
    iss: &'a str,
    sub: &'a str,
    jti: String,
    nbf: u64,
    iat: u64,
    exp: u64,
}

#[derive(serde::Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: u64,
}

#[derive(serde::Deserialize)]
struct TokenRefusal {
    error: Option<String>,
    error_description: Option<String>,
}

struct Held {
    credential: Arc<AzureCredential>,
    expires: SystemTime,
}

/// A store credential: a storage token, signed in for with the certificate
/// and renewed as it nears expiry. Concurrent requests share one sign-in.
pub(crate) struct ClientCertificate {
    client_id: String,
    tenant_id: String,
    token_url: String,
    signer: SigningCertificate,
    http: reqwest::Client,
    held: tokio::sync::Mutex<Option<Held>>,
}

impl std::fmt::Debug for ClientCertificate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "AzureClientCertificate({} in {})",
            self.client_id, self.tenant_id
        )
    }
}

impl ClientCertificate {
    pub(crate) fn new(tenant_id: &str, client_id: &str, pem_text: &str) -> Result<Self> {
        Self::with_endpoint(tenant_id, client_id, pem_text, AUTHORITY, token_client()?)
    }

    /// `authority` is Entra's in production; a test names its own.
    pub(crate) fn with_endpoint(
        tenant_id: &str,
        client_id: &str,
        pem_text: &str,
        authority: &str,
        http: reqwest::Client,
    ) -> Result<Self> {
        Ok(Self {
            client_id: client_id.to_string(),
            tenant_id: tenant_id.to_string(),
            token_url: format!("{authority}/{tenant_id}/oauth2/v2.0/token"),
            signer: SigningCertificate::from_pem(pem_text)?,
            http,
            held: tokio::sync::Mutex::default(),
        })
    }

    fn assertion(&self) -> Result<String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let issued = now.saturating_sub(CLOCK_SKEW_SECS);
        let claims = Claims {
            aud: &self.token_url,
            iss: &self.client_id,
            sub: &self.client_id,
            jti: format!("{:032x}", rand::random::<u128>()),
            nbf: issued,
            iat: issued,
            exp: now + ASSERTION_LIFETIME_SECS,
        };
        self.signer.sign(&claims)
    }

    fn unreachable(&self, error: &reqwest::Error) -> DeltaError {
        let mut said = error.to_string();
        let mut source = std::error::Error::source(error);
        while let Some(cause) = source {
            said.push_str(": ");
            said.push_str(&cause.to_string());
            source = cause.source();
        }
        DeltaError::Config(format!(
            "the certificate sign-in of client '{}' in tenant '{}' could not reach Microsoft \
             Entra's token endpoint: {said}",
            self.client_id, self.tenant_id
        ))
    }

    fn refused(&self, message: String) -> DeltaError {
        DeltaError::Config(format!(
            "Microsoft Entra refused the certificate sign-in of client '{}' in tenant '{}': \
             {message}",
            self.client_id, self.tenant_id
        ))
    }

    async fn sign_in(&self) -> Result<Held> {
        let assertion = self.assertion()?;
        let response = self
            .http
            .post(&self.token_url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", self.client_id.as_str()),
                ("scope", STORAGE_SCOPE),
                ("client_assertion_type", ASSERTION_TYPE),
                ("client_assertion", assertion.as_str()),
            ])
            .send()
            .await
            .map_err(|e| self.unreachable(&e))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(|e| self.refused(format!("the token response was cut off ({e})")))?;
        if !status.is_success() {
            // Entra's description leads with its AADSTS code, which says what
            // to fix; the rest of it is trace and correlation ids.
            let said = serde_json::from_slice::<TokenRefusal>(&body)
                .ok()
                .and_then(|r| r.error_description.or(r.error))
                .and_then(|d| d.lines().next().map(str::to_string))
                .unwrap_or_else(|| "no reason given".to_string());
            return Err(self.refused(format!("{said} (HTTP {status})")));
        }
        let token: TokenResponse = serde_json::from_slice(&body)
            .map_err(|_| self.refused("the token response is not a token".to_string()))?;
        Ok(Held {
            credential: Arc::new(AzureCredential::BearerToken(token.access_token)),
            expires: SystemTime::now() + Duration::from_secs(token.expires_in),
        })
    }
}

/// The client a sign-in is sent with. Not the SSRF-guarded one: the URL is
/// Entra's own, with a validated tenant, and the guard's resolver also
/// resolves a configured proxy, refusing one named by an internal host. So
/// the proxy and the resolver are the system's, as for a client secret,
/// whose sign-in `object_store` sends.
fn token_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TOKEN_TIMEOUT)
        .build()
        .map_err(|e| DeltaError::Config(format!("Azure sign-in client: {e}")))
}

#[async_trait]
impl CredentialProvider for ClientCertificate {
    type Credential = AzureCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AzureCredential>> {
        let mut held = self.held.lock().await;
        if let Some(usable) = held
            .as_ref()
            .filter(|h| SystemTime::now() + REFRESH_MARGIN < h.expires)
        {
            return Ok(usable.credential.clone());
        }
        match self.sign_in().await {
            Ok(fresh) => {
                let credential = fresh.credential.clone();
                *held = Some(fresh);
                Ok(credential)
            }
            // Renewal starts inside the margin, so a token that failed to
            // renew may still be good: read on with it rather than fail a
            // request over an Entra blip.
            Err(e) => match held.as_ref().filter(|h| SystemTime::now() < h.expires) {
                Some(still_valid) => {
                    tracing::warn!(error = %e, "Azure certificate sign-in did not renew; reading on with the held token");
                    Ok(still_valid.credential.clone())
                }
                None => Err(object_store::Error::Generic {
                    store: "MicrosoftAzure",
                    source: Box::new(e),
                }),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    const TENANT: &str = "11111111-2222-3333-4444-555555555555";
    const CLIENT: &str = "app-id";
    const KEY_PKCS8: &str = include_str!("../tests/testdata/azure_cert/key-pkcs8.pem");
    const KEY_PKCS1: &str = include_str!("../tests/testdata/azure_cert/key-pkcs1.pem");
    const CERT: &str = include_str!("../tests/testdata/azure_cert/cert.pem");
    const PUBLIC_KEY: &str = include_str!("../tests/testdata/azure_cert/public-key.pem");
    const EC_KEY: &str = include_str!("../tests/testdata/azure_cert/ec-key.pem");
    const OTHER_CERT: &str = include_str!("../tests/testdata/azure_cert/other-cert.pem");
    const KEY_1024: &str = include_str!("../tests/testdata/azure_cert/key-1024.pem");
    const CERT_1024: &str = include_str!("../tests/testdata/azure_cert/cert-1024.pem");

    fn bundle() -> String {
        format!("{KEY_PKCS8}{CERT}")
    }

    fn credential(server: &MockServer, pem_text: &str) -> ClientCertificate {
        ClientCertificate::with_endpoint(
            TENANT,
            CLIENT,
            pem_text,
            &server.uri(),
            reqwest::Client::new(),
        )
        .unwrap()
    }

    fn token_route() -> String {
        format!("/{TENANT}/oauth2/v2.0/token")
    }

    fn form(request: &Request) -> std::collections::HashMap<String, String> {
        url::form_urlencoded::parse(&request.body)
            .into_owned()
            .collect()
    }

    /// The certificate's SHA-256 thumbprint, as Entra matches it against the
    /// app registration: of the certificate's DER, not of the PEM text.
    fn expected_thumbprint() -> String {
        let der = pem::parse(CERT).unwrap();
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(der.contents()))
    }

    #[test]
    fn a_key_with_its_certificate_is_accepted_in_either_order_and_key_form() {
        for text in [
            format!("{KEY_PKCS8}{CERT}"),
            format!("{CERT}{KEY_PKCS8}"),
            format!("{CERT}{KEY_PKCS1}"),
        ] {
            let signer = SigningCertificate::from_pem(&text).unwrap();
            assert_eq!(signer.thumbprint, expected_thumbprint());
        }
    }

    /// A bundle carrying an issuer before the app's certificate, as a chain
    /// export may, names the app's.
    #[test]
    fn the_certificate_is_the_one_issued_for_the_key() {
        let signer =
            SigningCertificate::from_pem(&format!("{OTHER_CERT}{KEY_PKCS8}{CERT}")).unwrap();
        assert_eq!(signer.thumbprint, expected_thumbprint());
        let said = SigningCertificate::from_pem(&format!("{KEY_PKCS8}{OTHER_CERT}"))
            .unwrap_err()
            .to_string();
        assert!(said.contains("none of its certificates"), "{said}");
    }

    #[test]
    fn what_cannot_sign_in_is_refused_without_quoting_the_text() {
        for (text, says) in [
            ("hunter2".to_string(), "is not PEM"),
            (KEY_PKCS8.to_string(), "no CERTIFICATE block"),
            (CERT.to_string(), "no private key"),
            (format!("{EC_KEY}{CERT}"), "not an RSA key"),
            (
                format!(
                    "-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----\n{CERT}"
                ),
                "encrypted",
            ),
            (
                format!(
                    "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\n\
                     DEK-Info: AES-128-CBC,00112233445566778899AABBCCDDEEFF\n\nAAAA\n\
                     -----END RSA PRIVATE KEY-----\n{CERT}"
                ),
                "encrypted",
            ),
            (format!("{KEY_1024}{CERT_1024}"), "shorter than 2048 bits"),
        ] {
            let said = SigningCertificate::from_pem(&text).unwrap_err().to_string();
            assert!(said.contains(says), "{said}");
            assert!(!said.contains("hunter2") && !said.contains("MII"), "{said}");
        }
        assert!(!format!("{:?}", SigningCertificate::from_pem(&bundle()).unwrap()).contains("MII"));
    }

    /// The assertion is what Entra checks: signed with the certificate's key
    /// under PS256, naming the certificate by thumbprint, for this tenant's
    /// token endpoint and no other, and short-lived.
    #[tokio::test]
    async fn the_assertion_is_signed_for_this_tenant_and_names_the_certificate() {
        let server = MockServer::start().await;
        let assertion = credential(&server, &bundle()).assertion().unwrap();

        let header = jsonwebtoken::decode_header(&assertion).unwrap();
        assert_eq!(header.alg, jsonwebtoken::Algorithm::PS256);
        assert_eq!(
            header.x5t_s256.as_deref(),
            Some(expected_thumbprint().as_str())
        );

        let audience = format!("{}{}", server.uri(), token_route());
        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::PS256);
        validation.set_audience(&[&audience]);
        validation.set_issuer(&[CLIENT]);
        validation.set_required_spec_claims(&["exp", "nbf", "aud", "iss", "sub"]);
        let decoded = jsonwebtoken::decode::<serde_json::Value>(
            &assertion,
            &jsonwebtoken::DecodingKey::from_rsa_pem(PUBLIC_KEY.as_bytes()).unwrap(),
            &validation,
        )
        .expect("signed by the certificate's key, for this endpoint");
        let claims = decoded.claims;
        assert_eq!(claims["sub"], CLIENT);
        let lifetime = claims["exp"].as_u64().unwrap() - claims["nbf"].as_u64().unwrap();
        assert!(lifetime <= ASSERTION_LIFETIME_SECS + CLOCK_SKEW_SECS);
        // A fresh id each time: Entra refuses a replayed assertion.
        let again = credential(&server, &bundle()).assertion().unwrap();
        let jti = |a: &str| {
            let payload = a.split('.').nth(1).unwrap();
            let json = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(payload)
                .unwrap();
            serde_json::from_slice::<serde_json::Value>(&json).unwrap()["jti"].clone()
        };
        assert_ne!(jti(&assertion), jti(&again));
    }

    #[tokio::test]
    async fn a_sign_in_asks_for_a_storage_token_and_is_reused_until_near_expiry() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(token_route()))
            .and(body_string_contains("grant_type=client_credentials"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "token_type": "Bearer", "expires_in": 3599, "access_token": "storage-token",
            })))
            .expect(1)
            .mount(&server)
            .await;
        let provider = credential(&server, &bundle());
        for _ in 0..3 {
            let credential = provider.get_credential().await.unwrap();
            assert!(
                matches!(credential.as_ref(), AzureCredential::BearerToken(t) if t == "storage-token")
            );
        }
        let requests = server.received_requests().await.unwrap();
        let sent = form(&requests[0]);
        assert_eq!(sent["scope"], STORAGE_SCOPE);
        assert_eq!(sent["client_id"], CLIENT);
        assert_eq!(sent["client_assertion_type"], ASSERTION_TYPE);
        assert!(!sent.contains_key("client_secret"));
    }

    #[tokio::test]
    async fn a_token_inside_the_refresh_margin_is_renewed() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(token_route()))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "expires_in": 60, "access_token": "short-lived",
            })))
            .expect(2)
            .mount(&server)
            .await;
        let provider = credential(&server, &bundle());
        provider.get_credential().await.unwrap();
        provider.get_credential().await.unwrap();
    }

    /// Renewal starts inside the margin, while the held token still works:
    /// a renewal Entra refuses reads on with it.
    #[tokio::test]
    async fn a_failed_renewal_reads_on_with_the_token_still_held() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(token_route()))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "expires_in": 120, "access_token": "held",
            })))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(token_route()))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;
        let provider = credential(&server, &bundle());
        provider.get_credential().await.unwrap();
        let again = provider.get_credential().await.unwrap();
        assert!(matches!(again.as_ref(), AzureCredential::BearerToken(t) if t == "held"));
    }

    /// A proxy named by an internal host is reached through the same
    /// resolver as a token endpoint so named: the system's.
    #[tokio::test]
    async fn the_token_endpoint_is_reached_by_a_name_that_resolves_to_an_internal_address() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(token_route()))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "expires_in": 3599, "access_token": "storage-token",
            })))
            .expect(1)
            .mount(&server)
            .await;
        let by_name = format!("http://localhost:{}", server.address().port());
        let provider = ClientCertificate::with_endpoint(
            TENANT,
            CLIENT,
            &bundle(),
            &by_name,
            token_client().unwrap(),
        )
        .unwrap();
        provider.get_credential().await.unwrap();
    }

    #[tokio::test]
    async fn an_endpoint_not_reached_is_not_said_to_have_refused() {
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let authority = format!("http://127.0.0.1:{}", closed.local_addr().unwrap().port());
        drop(closed);
        let error = ClientCertificate::with_endpoint(
            TENANT,
            CLIENT,
            &bundle(),
            &authority,
            token_client().unwrap(),
        )
        .unwrap()
        .get_credential()
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("could not reach"), "{error}");
        assert!(
            !error.contains("refused the certificate sign-in"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_refusal_says_entras_reason_and_whose_sign_in_it_was() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(token_route()))
            .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": "invalid_client",
                "error_description": "AADSTS700027: The certificate with identifier used to sign the client assertion is not registered on application.\r\nTrace ID: t\r\nCorrelation ID: c",
            })))
            .mount(&server)
            .await;
        let error = credential(&server, &bundle())
            .get_credential()
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("AADSTS700027"), "{error}");
        assert!(
            error.contains("client 'app-id'") && error.contains(TENANT),
            "{error}"
        );
        assert!(!error.contains("Trace ID"), "{error}");
        // The store's own wording, which callers already classify.
        assert!(error.starts_with("Generic MicrosoftAzure error"), "{error}");
    }
}
