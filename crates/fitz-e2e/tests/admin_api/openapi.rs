//! `public/openapi.yml`, read for the tests that compare the admin API with it.

use super::common::Method;
use serde_json::Value;

const DESCRIPTION: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../public/openapi.yml");

pub(crate) fn description() -> Value {
    let text = std::fs::read_to_string(DESCRIPTION).expect("read openapi.yml");
    serde_norway::from_str(&text).expect("openapi.yml is YAML")
}

pub(crate) struct Operation<'a> {
    pub(crate) method: Method,
    pub(crate) path: &'a str,
    pub(crate) responses: &'a Value,
}

pub(crate) fn operations(document: &Value) -> Vec<Operation<'_>> {
    let paths = document["paths"].as_object().expect("paths");
    paths
        .iter()
        .flat_map(|(path, item)| {
            let item = item.as_object().expect("path item");
            item.iter().filter_map(move |(key, operation)| {
                let method = match key.as_str() {
                    "get" => Method::GET,
                    "post" => Method::POST,
                    "delete" => Method::DELETE,
                    "parameters" | "summary" | "description" => return None,
                    other => panic!("{path}: unknown method {other}"),
                };
                Some(Operation {
                    method,
                    path,
                    responses: &operation["responses"],
                })
            })
        })
        .collect()
}
