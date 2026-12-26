//! The client against a live HTTP server.

use std::sync::Arc;
use std::time::Duration;

use fluree_db_http::{
    Answer, ApiClient, ApiGsConfig, ApiMapping, ConnectionError, Limits, RenderedRequest, Values,
};
use fluree_db_iceberg::auth::{AuthConfig, IdentityContext};
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const MAPPING: &str = r#"{
  "version": 1,
  "@context": {"ex": "http://ex/"},
  "subject": "any",
  "request": {
    "get": "/payees/{id}",
    "query": {"of": "{id}"},
    "headers": {"X-Request-Id": "{new.uuid}"}
  },
  "node": {"@id": "http://ex/payee/{id}", "ex:status": "$.status"}
}"#;

fn client(server: &MockServer, change: impl FnOnce(&mut ApiGsConfig)) -> ApiClient {
    let mut config = ApiGsConfig::new(format!("{}/v1/", server.uri()));
    change(&mut config);
    let auth = config
        .auth
        .create_provider_arc(&IdentityContext::default())
        .unwrap();
    ApiClient::new(&config, auth).unwrap()
}

async fn ask(client: &ApiClient, id: &str) -> Result<Answer, ConnectionError> {
    ask_with(client, MAPPING, id).await
}

async fn ask_with(client: &ApiClient, mapping: &str, id: &str) -> Result<Answer, ConnectionError> {
    let mapping = ApiMapping::compile("payees", mapping).unwrap();
    let mut values = Values::default();
    values.insert("id", id);
    for (name, value) in Values::generated() {
        values.insert(name, value);
    }
    let request = mapping.render_request(&values)?;
    send(client, &mapping, &request, &Values::default()).await
}

async fn send(
    client: &ApiClient,
    mapping: &ApiMapping,
    request: &RenderedRequest,
    session: &Values,
) -> Result<Answer, ConnectionError> {
    let name = mapping.describe_request();
    client
        .send(request, &name, mapping.is_repeatable(), session)
        .await
}

async fn answering(response: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(response)
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn a_request_goes_under_the_base_path_with_the_connections_headers() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/payees/a%2Fb"))
        .and(query_param("of", "a/b"))
        .and(header("authorization", "Bearer sesame"))
        .and(header("x-api-key", "k1"))
        .and(header("accept", "application/json"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"status": "OPEN"}"#))
        .mount(&server)
        .await;
    let client = client(&server, |config| {
        config.auth = AuthConfig::Bearer {
            token: "sesame".into(),
        };
        config.headers.insert("X-Api-Key".into(), "k1".into());
    });
    assert_eq!(
        ask(&client, "a/b").await.unwrap(),
        Answer::Body(Arc::from(r#"{"status": "OPEN"}"#))
    );
}

/// One client serves every caller, each with a token of their own.
#[tokio::test]
async fn a_connection_can_send_the_callers_own_credential() {
    let server = answering(ResponseTemplate::new(200).set_body_string("{}")).await;
    let client = client(&server, |config| {
        config.session_headers.insert(
            "Authorization".into(),
            "Bearer {session.accessToken}".into(),
        );
    });
    let mapping = ApiMapping::compile("payees", MAPPING).unwrap();
    let mut values = Values::default();
    for (name, value) in [("id", "1"), ("new.uuid", "u")] {
        values.insert(name, value);
    }
    let request = mapping.render_request(&values).unwrap();
    for token in ["ada-token", "bo-token"] {
        let mut session = Values::default();
        session.insert("session.accessToken", token);
        send(&client, &mapping, &request, &session).await.unwrap();
        let sent = server.received_requests().await.unwrap();
        let sent = &sent.last().unwrap().headers;
        assert_eq!(sent["authorization"], format!("Bearer {token}"));
        assert_eq!(sent.get_all("authorization").iter().count(), 1);
    }
    for (value, reason) in [
        (None, "no value for `session.accessToken`"),
        (Some(""), "no value for `session.accessToken`"),
        (Some("secret\r\nX-Admin: 1"), "cannot hold"),
        (Some("secrét"), "cannot hold"),
    ] {
        let mut session = Values::default();
        if let Some(value) = value {
            session.insert("session.accessToken", value);
        }
        let error = send(&client, &mapping, &request, &session)
            .await
            .unwrap_err();
        let error = error.to_string();
        assert!(error.contains(reason) && !error.contains("secr"), "{error}");
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

/// A segment that a URL parser would resolve away never reaches the API, and
/// neither does one that would leave the base path.
#[tokio::test]
async fn a_key_cannot_change_what_is_asked_for() {
    let server = answering(ResponseTemplate::new(200).set_body_string("{}")).await;
    let client = client(&server, |_| {});
    for id in ["..", ".", "", "../admin", r"..\admin"] {
        assert!(ask(&client, id).await.is_err(), "{id:?}");
    }
    for id in ["a/b", "%2e%2e", "a?b=c", "a#b", r"a\b", "a b", "é"] {
        ask(&client, id)
            .await
            .unwrap_or_else(|e| panic!("{id}: {e}"));
    }
    for request in server.received_requests().await.unwrap() {
        let path = request.url.path();
        assert!(path.starts_with("/v1/payees/"), "{path}");
        assert_eq!(path.matches('/').count(), 3, "{path}");
        assert_eq!(request.url.query_pairs().count(), 1);
    }
}

#[tokio::test]
async fn nothing_there_is_an_answer_and_any_other_failure_is_not() {
    for status in [404, 410, 204] {
        let server = answering(ResponseTemplate::new(status)).await;
        let answer = ask(&client(&server, |_| {}), "1").await.unwrap();
        assert_eq!(answer, Answer::Nothing);
    }
    for (status, reason) in [
        (401, "credentials"),
        (403, "credentials"),
        (500, "500"),
        (302, "redirects are not followed"),
        (202, "202"),
    ] {
        let response = ResponseTemplate::new(status)
            .insert_header("location", "http://example.com/")
            .set_body_string("secret detail");
        let server = answering(response).await;
        let error = ask(&client(&server, |_| {}), "k-17").await.unwrap_err();
        let error = error.to_string();
        assert!(error.contains(reason), "{status}: {error}");
        assert!(
            error.starts_with("GET /payees/{id}?of={id}: "),
            "names the request by its template: {error}"
        );
        assert!(
            !error.contains("secret") && !error.contains("k-17"),
            "{error}"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn a_busy_api_is_asked_again_with_the_same_request() {
    let server = MockServer::start().await;
    for status in [503, 429] {
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(status).insert_header("retry-after", "0"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&server)
        .await;
    ask(&client(&server, |_| {}), "1").await.unwrap();
    let sent = server.received_requests().await.unwrap();
    assert_eq!(sent.len(), 3);
    let ids: std::collections::HashSet<_> = sent
        .iter()
        .map(|r| r.headers.get("x-request-id").unwrap().clone())
        .collect();
    assert_eq!(ids.len(), 1, "a retry is the same call");
}

#[tokio::test]
async fn an_api_that_stays_busy_fails_the_call() {
    let response = ResponseTemplate::new(429).insert_header("retry-after", "3600");
    let server = answering(response).await;
    let error = ask(&client(&server, |_| {}), "1").await.unwrap_err();
    assert!(error.to_string().contains("`retry_secs`"), "{error}");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

/// A token endpoint can quote what it was sent, and a query's caller may read
/// the error.
#[tokio::test]
async fn a_refused_credential_is_told_without_the_issuers_words() {
    let api = answering(ResponseTemplate::new(200).set_body_string("{}")).await;
    for refusal in [
        ResponseTemplate::new(401).set_body_string("client_secret `hunter2` is not valid"),
        ResponseTemplate::new(200).set_body_string("hunter2"),
    ] {
        let issuer = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(refusal)
            .mount(&issuer)
            .await;
        let client = client(&api, |config| {
            config.auth = AuthConfig::OAuth2ClientCredentials {
                token_url: format!("{}/token", issuer.uri()),
                client_id: "id".into(),
                client_secret: "hunter2".into(),
                scope: None,
                audience: None,
            };
        });
        let error = ask(&client, "1").await.unwrap_err();
        assert!(matches!(error, ConnectionError::Auth), "{error:?}");
        assert_eq!(
            error.to_string(),
            "the credential could not be obtained; check the source's `auth`"
        );
        assert!(!issuer.received_requests().await.unwrap().is_empty());
    }
    assert!(api.received_requests().await.unwrap().is_empty());
}

const SEARCH: &str = r#"{
  "version": 1,
  "@context": {"ex": "http://ex/"},
  "subject": "any",
  "request": {"post": "/search", "body": {"where": {"id": "{id}", "deep": [1.50, null]}}},
  "node": {"@from": "$.hits[*]", "@id": "http://ex/payee/{$.id}/of/{id}", "ex:status": "$.status"}
}"#;

/// A `POST` may not be a read twice over, so only its author can say that one is
/// sent again.
#[tokio::test]
async fn a_post_sends_its_body_and_is_repeated_only_if_it_says_so() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&server)
        .await;
    let once = client(&server, |_| {});
    let error = ask_with(&once, SEARCH, "a\"b")
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("POST /search: the API answered 429") && error.contains("`repeatable`"),
        "{error}"
    );
    let sent = server.received_requests().await.unwrap();
    let [sent] = sent.as_slice() else {
        panic!("one request: {sent:?}");
    };
    assert_eq!(sent.headers["content-type"], "application/json");
    assert_eq!(
        String::from_utf8_lossy(&sent.body),
        r#"{"where":{"id":"a\"b","deep":[1.50,null]}}"#
    );

    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&server)
        .await;
    let repeatable = SEARCH.replace("\"post\"", "\"repeatable\": true, \"post\"");
    ask_with(&once, &repeatable, "1").await.unwrap();
    let sent = server.received_requests().await.unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].body, sent[1].body);
}

/// The last of these waits longer than `retry_secs` for its turn. The API has not
/// seen it yet, so it still has all of that to be asked again.
#[tokio::test]
async fn a_wait_for_a_slot_is_not_a_wait_on_the_api() {
    let server = MockServer::start().await;
    let asked = std::sync::Mutex::new(std::collections::HashSet::new());
    Mock::given(method("GET"))
        .respond_with(move |request: &wiremock::Request| {
            let first = asked.lock().unwrap().insert(request.url.path().to_owned());
            let answer = match first {
                true => ResponseTemplate::new(429),
                false => ResponseTemplate::new(200).set_body_string("{}"),
            };
            answer.set_delay(Duration::from_millis(200))
        })
        .mount(&server)
        .await;
    let client = client(&server, |config| {
        config.limits.in_flight = 1;
        config.limits.retry_secs = 1;
    });
    let client = Arc::new(client);
    let mut asking = tokio::task::JoinSet::new();
    for id in 1..=7 {
        let client = Arc::clone(&client);
        asking.spawn(async move { ask(&client, &id.to_string()).await });
    }
    while let Some(answer) = asking.join_next().await {
        answer.unwrap().unwrap();
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 14);
}

/// Neither no wait at all nor one of any length is taken at its word.
#[tokio::test]
async fn an_api_is_not_asked_again_without_a_pause() {
    let response = ResponseTemplate::new(503).insert_header("retry-after", "0");
    let server = answering(response).await;
    let error = ask(&client(&server, |c| c.limits.retry_secs = 2), "1").await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("`retry_secs` limit of 2 s"), "{error}");
    // After 0, 0.25, 0.75 and 1.75 s.
    let asked = server.received_requests().await.unwrap().len();
    assert!((2..=4).contains(&asked), "{asked}");

    let longest = u64::MAX.to_string();
    let response = ResponseTemplate::new(503).insert_header("retry-after", longest.as_str());
    let server = answering(response).await;
    let error = ask(&client(&server, |c| c.limits.retry_secs = u64::MAX), "1").await;
    assert!(error.unwrap_err().to_string().contains("`retry_secs`"));
}

/// A limit of any size it accepts is one it can run with.
#[tokio::test]
async fn the_largest_limits_can_be_used() {
    let server = answering(ResponseTemplate::new(200).set_body_string("{}")).await;
    let client = client(&server, |config| {
        config.limits = Limits {
            calls_per_query: usize::MAX,
            in_flight_per_query: usize::MAX,
            in_flight: tokio::sync::Semaphore::MAX_PERMITS,
            timeout_secs: u64::MAX,
            retry_secs: u64::MAX,
            response_bytes: usize::MAX,
            kept_bytes: usize::MAX,
        };
    });
    ask(&client, "1").await.unwrap();
}

/// Each goes over the one before: the client's own, the mapping's, the
/// connection's.
#[tokio::test]
async fn a_mapping_can_ask_for_another_media_type() {
    let server = answering(ResponseTemplate::new(200).set_body_string("{}")).await;
    let mapping = MAPPING.replace(
        r#""X-Request-Id": "{new.uuid}""#,
        r#""accept": "application/vnd.example+json", "X-Of": "mapping""#,
    );
    let client = client(&server, |config| {
        config.headers.insert("x-of".into(), "connection".into());
    });
    ask_with(&client, &mapping, "1").await.unwrap();
    let sent = &server.received_requests().await.unwrap()[0].headers;
    assert_eq!(sent["accept"], "application/vnd.example+json");
    assert_eq!(sent.get_all("accept").iter().count(), 1);
    assert_eq!(sent["x-of"], "connection");
}

#[tokio::test]
async fn a_slow_or_large_answer_is_an_error() {
    let slow = ResponseTemplate::new(200).set_delay(Duration::from_secs(5));
    let server = answering(slow).await;
    let error = ask(&client(&server, |c| c.limits.timeout_secs = 1), "1").await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("`timeout_secs` limit of 1 s"), "{error}");
    assert!(!error.contains("127.0.0.1"), "no URL: {error}");

    let server = answering(ResponseTemplate::new(200).set_body_string("x".repeat(100))).await;
    let error = ask(&client(&server, |c| c.limits.response_bytes = 99), "1").await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("`response_bytes` limit of 99"), "{error}");
}
