use super::{RoleFile, WorkloadToken};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct KubernetesFile {
    pub(super) issuer: String,
    pub(super) jwks_url: String,
    pub(super) audience: String,
    pub(super) bindings: Vec<RoleFile>,
}

impl KubernetesFile {
    pub(super) fn validate_endpoints(&self) -> Result<(), String> {
        for endpoint in [&self.issuer, &self.jwks_url] {
            crate::auth::validate_jwks_url(endpoint, false)?;
            let url = url::Url::parse(endpoint).map_err(|error| error.to_string())?;
            if url.query().is_some() {
                return Err("Kubernetes workload URLs must not include a query".into());
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct PodIdentity {
    namespace: String,
    serviceaccount: ObjectReference,
    pod: ObjectReference,
}

#[derive(Deserialize)]
struct ObjectReference {
    name: String,
    uid: String,
}

pub(super) fn valid_subject(subject: &str) -> bool {
    subject
        .strip_prefix("system:serviceaccount:")
        .and_then(|parts| parts.split_once(':'))
        .is_some_and(|(namespace, name)| {
            namespace.len() <= 63
                && dns_label(namespace)
                && name.len() <= 253
                && name.split('.').all(dns_label)
        })
}

fn dns_label(label: &str) -> bool {
    !label.is_empty()
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

pub(super) fn bound_subject(token: &WorkloadToken) -> Option<&str> {
    let identity = PodIdentity::deserialize(token.kubernetes.as_ref()?).ok()?;
    let subject = format!(
        "system:serviceaccount:{}:{}",
        identity.namespace, identity.serviceaccount.name
    );

    (token.sub == subject
        && valid_subject(&subject)
        && !identity.serviceaccount.uid.is_empty()
        && !identity.pod.name.is_empty()
        && !identity.pod.uid.is_empty())
    .then_some(&token.sub)
}
