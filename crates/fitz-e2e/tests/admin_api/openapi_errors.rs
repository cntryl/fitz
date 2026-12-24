//! `public/openapi.yml` declares the errors that the admin router sends.

use super::common::*;
use super::openapi::{description, operations, Operation};
use serde_json::Value;

const ERROR_SCHEMA: &str = "#/components/schemas/Error";

/// The schema of the JSON body of a declared response. A response is written
/// in place or names a shared component.
fn body_schema<'a>(document: &'a Value, response: &'a Value) -> Option<&'a str> {
    let response = match response["$ref"].as_str() {
        Some(reference) => {
            let name = reference.strip_prefix("#/components/responses/")?;
            &document["components"]["responses"][name]
        }
        None => response,
    };
    response["content"]["application/json"]["schema"]["$ref"].as_str()
}

fn has_route_family(operation: &Operation<'_>) -> bool {
    operation.path.contains("{family}")
}

fn has_names(operation: &Operation<'_>) -> bool {
    operation.path.contains("{realm}")
}

/// The path for `family`, with `name` for every realm, area, resource and
/// operation.
fn uri(operation: &Operation<'_>, family: u64, name: &str) -> String {
    operation
        .path
        .replace("{family}", &family.to_string())
        .replace("{realm}", name)
        .replace("{area}", name)
        .replace("{resource}", name)
        .replace("{operation}", name)
        .replace("{message_id}", "1")
}

/// What is wrong with the answer to one operation. An error must be declared
/// with the body that was sent, and `expected` is the status the state causes.
async fn gap(
    document: &Value,
    runtime: &Arc<Runtime>,
    cookie: Option<&str>,
    operation: &Operation<'_>,
    uri: &str,
    expected: Option<u16>,
) -> Option<String> {
    let mut request = hyper::http::Request::builder()
        .method(operation.method.clone())
        .uri(uri)
        .header("host", "localhost")
        .header("origin", "http://localhost");
    if let Some(cookie) = cookie {
        request = request.header(COOKIE, cookie);
    }
    let response = fitz::api::admin::handlers::handle_request(
        request.body(Body::default()).unwrap(),
        runtime.clone(),
    )
    .await
    .unwrap();
    let status = response.status().as_u16();
    let bytes = body::to_bytes(response.into_body()).await.unwrap();
    let name = format!("{} {}", operation.method, operation.path);

    if let Some(expected) = expected.filter(|expected| *expected != status) {
        return Some(format!("{name}: answered {status}, not {expected}"));
    }
    if status < 400 {
        return None;
    }
    let Some(declared) = operation.responses.get(&status.to_string()) else {
        return Some(format!("{name}: {status} is not declared"));
    };
    let schema = body_schema(document, declared);
    let sent: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    if schema != Some(ERROR_SCHEMA) || !sent["error"].is_string() {
        let sent = String::from_utf8_lossy(&bytes);
        return Some(format!(
            "{name}: {status} declares {schema:?} and sends {sent}"
        ));
    }
    None
}

#[tokio::test]
#[serial]
async fn should_declare_the_error_for_a_request_without_a_session() {
    // Arrange
    let document = description();
    let runtime = test_runtime();
    let mut gaps = Vec::new();

    // Act
    for operation in operations(&document) {
        let expected = has_route_family(&operation).then_some(401);
        gaps.extend(
            gap(
                &document,
                &runtime,
                None,
                &operation,
                &uri(&operation, 1, "missing"),
                expected,
            )
            .await,
        );
    }

    // Assert
    assert_eq!(gaps, Vec::<String>::new());
}

#[tokio::test]
#[serial]
async fn should_declare_the_error_for_a_family_the_session_may_not_read() {
    // Arrange
    let _mode = EnvGuard::unset("FITZ_ADMIN_AUTH_MODE");
    let _families = EnvGuard::set("FITZ_ADMIN_ROUTE_FAMILIES", "2");
    let document = description();
    let runtime = test_runtime();
    let cookie = login_cookie(runtime.clone()).await;
    let mut gaps = Vec::new();

    // Act
    for operation in operations(&document) {
        let expected = has_route_family(&operation).then_some(403);
        gaps.extend(
            gap(
                &document,
                &runtime,
                Some(&cookie),
                &operation,
                &uri(&operation, 1, "missing"),
                expected,
            )
            .await,
        );
    }

    // Assert
    assert_eq!(gaps, Vec::<String>::new());
}

#[tokio::test]
#[serial]
async fn should_declare_the_error_for_a_family_that_is_not_provisioned() {
    // Arrange
    let document = description();
    let runtime = test_runtime();
    runtime.configure_route_families(&[1]);
    let cookie = login_cookie(runtime.clone()).await;
    let mut gaps = Vec::new();

    // Act
    for operation in operations(&document) {
        if has_route_family(&operation) {
            gaps.extend(
                gap(
                    &document,
                    &runtime,
                    Some(&cookie),
                    &operation,
                    &uri(&operation, 9, "missing"),
                    Some(404),
                )
                .await,
            );
        }
    }

    // Assert
    assert_eq!(gaps, Vec::<String>::new());
}

#[tokio::test]
#[serial]
async fn should_declare_the_error_of_a_broker_that_is_not_ready() {
    // Arrange
    let document = description();
    let runtime = test_runtime_not_ready();
    let cookie = login_cookie(runtime.clone()).await;
    let mut gaps = Vec::new();

    // Act
    for operation in operations(&document) {
        let expected = has_route_family(&operation).then_some(503);
        gaps.extend(
            gap(
                &document,
                &runtime,
                Some(&cookie),
                &operation,
                &uri(&operation, 1, "missing"),
                expected,
            )
            .await,
        );
    }

    // Assert
    assert_eq!(gaps, Vec::<String>::new());
}

#[tokio::test]
#[serial]
async fn should_declare_the_error_for_a_name_that_does_not_exist() {
    // Arrange
    let document = description();
    let (runtime, _store) = queue_runtime_with_domains();
    let cookie = login_cookie(runtime.clone()).await;
    let mut gaps = Vec::new();

    // Act
    for operation in operations(&document) {
        if has_route_family(&operation) {
            gaps.extend(
                gap(
                    &document,
                    &runtime,
                    Some(&cookie),
                    &operation,
                    &uri(&operation, 1, "missing"),
                    None,
                )
                .await,
            );
        }
    }

    // Assert
    assert_eq!(gaps, Vec::<String>::new());
}

#[tokio::test]
#[serial]
async fn should_declare_the_error_for_a_family_out_of_range() {
    // Arrange
    let document = description();
    let runtime = test_runtime();
    let cookie = login_cookie(runtime.clone()).await;
    let family = u64::from(u32::MAX) + 1;
    let mut gaps = Vec::new();

    // Act
    for operation in operations(&document) {
        if has_route_family(&operation) {
            let uri = uri(&operation, family, "missing");
            gaps.extend(
                gap(
                    &document,
                    &runtime,
                    Some(&cookie),
                    &operation,
                    &uri,
                    Some(400),
                )
                .await,
            );
        }
    }

    // Assert
    assert_eq!(gaps, Vec::<String>::new());
}

#[tokio::test]
#[serial]
async fn should_declare_the_error_for_a_malformed_name() {
    // Arrange
    let document = description();
    let runtime = test_runtime();
    let cookie = login_cookie(runtime.clone()).await;
    let mut gaps = Vec::new();

    // Act
    for operation in operations(&document) {
        if has_names(&operation) {
            // A broken percent escape, then an encoded slash.
            for name in ["%zz", "a%2Fb"] {
                let uri = uri(&operation, 1, name);
                gaps.extend(
                    gap(
                        &document,
                        &runtime,
                        Some(&cookie),
                        &operation,
                        &uri,
                        Some(400),
                    )
                    .await,
                );
            }
        }
    }

    // Assert
    assert_eq!(gaps, Vec::<String>::new());
}
