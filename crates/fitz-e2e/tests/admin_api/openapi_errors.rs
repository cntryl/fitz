//! `public/openapi.yml` declares the errors that the admin router sends.

use super::common::*;

const DESCRIPTION: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../public/openapi.yml");
const ERROR_SCHEMA: &str = "#/components/schemas/Error";

/// One line of the description with the lines indented below it. This is the
/// structure of block YAML, which is all that the lookups here need.
struct Node {
    key: String,
    value: String,
    children: Vec<Node>,
}

impl Node {
    fn get(&self, key: &str) -> Option<&Node> {
        self.children.iter().find(|child| child.key == key)
    }

    fn at(&self, path: &[&str]) -> Option<&Node> {
        path.iter().try_fold(self, |node, key| node.get(key))
    }
}

fn unquote(text: &str) -> String {
    text.trim().trim_matches('"').to_string()
}

fn nodes(lines: &[(usize, &str)]) -> Vec<Node> {
    let mut found = Vec::new();
    let mut start = 0;
    while let Some(&(indent, text)) = lines.get(start) {
        let end = lines[start + 1..]
            .iter()
            .position(|&(other, _)| other <= indent)
            .map_or(lines.len(), |offset| start + 1 + offset);
        let (key, value) = text
            .split_once(": ")
            .unwrap_or((text.strip_suffix(':').unwrap_or(text), ""));
        found.push(Node {
            key: unquote(key),
            value: value.trim().to_string(),
            children: nodes(&lines[start + 1..end]),
        });
        start = end;
    }
    found
}

fn description() -> Node {
    let text = std::fs::read_to_string(DESCRIPTION).expect("read openapi.yml");
    let lines: Vec<_> = text
        .lines()
        .filter(|line| !line.trim().is_empty() && !line.trim_start().starts_with('#'))
        .map(|line| (line.len() - line.trim_start().len(), line.trim()))
        .collect();
    Node {
        key: String::new(),
        value: String::new(),
        children: nodes(&lines),
    }
}

/// The schema of the JSON body of a declared response. A response is written
/// in place, or names a shared component on its own line or in `{ $ref: ... }`.
fn body_schema(document: &Node, response: &Node) -> Option<String> {
    let reference = response
        .get("$ref")
        .map(|node| node.value.as_str())
        .or_else(|| response.value.split_once("$ref:").map(|(_, rest)| rest));
    let response = match reference {
        Some(reference) => {
            let name = unquote(reference.trim().trim_end_matches('}'));
            let name = name.strip_prefix("#/components/responses/")?;
            document.at(&["components", "responses", name])?
        }
        None => response,
    };
    let schema = response.at(&["content", "application/json", "schema", "$ref"])?;
    Some(unquote(&schema.value))
}

struct Operation<'a> {
    method: Method,
    path: &'a str,
    responses: &'a Node,
}

impl Operation<'_> {
    fn has_route_family(&self) -> bool {
        self.path.contains("{family}")
    }

    fn has_names(&self) -> bool {
        self.path.contains("{realm}")
    }

    /// The path for `family`, with `name` for every realm, area, resource and
    /// operation.
    fn uri(&self, family: u64, name: &str) -> String {
        self.path
            .replace("{family}", &family.to_string())
            .replace("{realm}", name)
            .replace("{area}", name)
            .replace("{resource}", name)
            .replace("{operation}", name)
            .replace("{message_id}", "1")
    }
}

fn operations(document: &Node) -> Vec<Operation<'_>> {
    let paths = document.get("paths").expect("paths");
    let operations: Vec<_> = paths
        .children
        .iter()
        .flat_map(|path| {
            path.children.iter().filter_map(move |operation| {
                let method = match operation.key.as_str() {
                    "get" => Method::GET,
                    "post" => Method::POST,
                    "delete" => Method::DELETE,
                    "parameters" | "summary" | "description" => return None,
                    other => panic!("{}: unknown method {other}", path.key),
                };
                Some(Operation {
                    method,
                    path: &path.key,
                    responses: operation.get("responses").expect("responses"),
                })
            })
        })
        .collect();
    // A description that was not understood must not pass for a correct one, so
    // count the operations a second time without the reader.
    let text = std::fs::read_to_string(DESCRIPTION).expect("read openapi.yml");
    let declared = text
        .lines()
        .filter(|line| line.trim_start().starts_with("operationId:"))
        .count();
    assert_eq!(operations.len(), declared);
    operations
}

/// What is wrong with the answer to one operation. An error must be declared
/// with the body that was sent, and `expected` is the status the state causes.
async fn gap(
    document: &Node,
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
    if schema.as_deref() != Some(ERROR_SCHEMA) || !sent["error"].is_string() {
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
        let expected = operation.has_route_family().then_some(401);
        gaps.extend(
            gap(
                &document,
                &runtime,
                None,
                &operation,
                &operation.uri(1, "missing"),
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
        let expected = operation.has_route_family().then_some(403);
        gaps.extend(
            gap(
                &document,
                &runtime,
                Some(&cookie),
                &operation,
                &operation.uri(1, "missing"),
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
        if operation.has_route_family() {
            gaps.extend(
                gap(
                    &document,
                    &runtime,
                    Some(&cookie),
                    &operation,
                    &operation.uri(9, "missing"),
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
        let expected = operation.has_route_family().then_some(503);
        gaps.extend(
            gap(
                &document,
                &runtime,
                Some(&cookie),
                &operation,
                &operation.uri(1, "missing"),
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
        if operation.has_route_family() {
            gaps.extend(
                gap(
                    &document,
                    &runtime,
                    Some(&cookie),
                    &operation,
                    &operation.uri(1, "missing"),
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
        if operation.has_route_family() {
            let uri = operation.uri(family, "missing");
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
        if operation.has_names() {
            // A broken percent escape, then an encoded slash.
            for name in ["%zz", "a%2Fb"] {
                let uri = operation.uri(1, name);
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
