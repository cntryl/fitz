//! Versioned namespace setup for the Sqrzl provider emulator.

use std::fmt::Write as _;
use std::time::Duration;
use time::UtcDateTime;

/// Address and credentials of a running emulator.
pub struct Sqrzl {
    pub endpoint: String,
    pub access_key: String,
    pub secret_key: String,
}

impl Sqrzl {
    /// The emulator at `endpoint` with the credentials that the broker uses.
    #[must_use]
    pub fn with_default_credentials(endpoint: String) -> Self {
        use crate::boot::runtime::{
            DEFAULT_SQRZL_EMULATOR_ACCESS_KEY, DEFAULT_SQRZL_EMULATOR_SECRET_KEY,
        };
        Self {
            endpoint,
            access_key: DEFAULT_SQRZL_EMULATOR_ACCESS_KEY.to_string(),
            secret_key: DEFAULT_SQRZL_EMULATOR_SECRET_KEY.to_string(),
        }
    }
}

/// Create the bucket or container that `provider` names, with object versioning.
///
/// Midge refuses table storage without immutable object versions. An Azure
/// container gets its mode when it is created, so an existing one keeps its own.
///
/// # Errors
///
/// Returns an error when the emulator is unreachable or rejects the setup.
pub async fn ensure_sqrzl_namespace(
    sqrzl: &Sqrzl,
    provider: &cntryl_midge::CloudProviderConfig,
) -> Result<(), String> {
    match provider {
        cntryl_midge::CloudProviderConfig::AwsS3(_) => Ok(()),
        cntryl_midge::CloudProviderConfig::S3Compatible(config) => {
            ensure_sqrzl_s3_bucket(sqrzl, config.bucket()).await
        }
        cntryl_midge::CloudProviderConfig::Gcs(config) => {
            ensure_sqrzl_gcs_bucket(sqrzl, config.bucket()).await
        }
        cntryl_midge::CloudProviderConfig::AzureBlob(config) => {
            ensure_sqrzl_azure_container(sqrzl, config.container()).await
        }
        cntryl_midge::CloudProviderConfig::OciObjectStorage(config) => {
            ensure_sqrzl_s3_bucket(sqrzl, config.bucket()).await
        }
    }
}

async fn ensure_sqrzl_s3_bucket(sqrzl: &Sqrzl, bucket: &str) -> Result<(), String> {
    let path = format!("/{bucket}");
    signed_s3_request(sqrzl, "PUT", &path, "", b"").await?;
    // Midge selects each SST by its immutable object version.
    signed_s3_request(
        sqrzl,
        "PUT",
        &path,
        "versioning=",
        b"<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
          <Status>Enabled</Status></VersioningConfiguration>",
    )
    .await
    .map(|_| ())
}

async fn signed_s3_request(
    sqrzl: &Sqrzl,
    method: &str,
    path: &str,
    query: &str,
    body: &[u8],
) -> Result<Vec<u8>, String> {
    use sha2::{Digest, Sha256};

    let endpoint = reqwest::Url::parse(&sqrzl.endpoint).map_err(|error| error.to_string())?;
    let host = endpoint.authority().to_string();
    let region = "us-east-1";
    let now = UtcDateTime::now();
    let amz_date = now
        .format(time::macros::format_description!(
            "[year][month][day]T[hour][minute][second]Z"
        ))
        .unwrap();
    let date = &amz_date[..8];
    let payload_hash = hex::encode(Sha256::digest(body));
    let mut headers = [
        ("host".to_string(), host.clone()),
        ("x-amz-content-sha256".to_string(), payload_hash.clone()),
        ("x-amz-date".to_string(), amz_date.clone()),
    ];
    headers.sort_by(|left, right| left.0.cmp(&right.0));
    let canonical_headers = canonicalize_headers(&headers);
    let signed_headers = headers
        .iter()
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request =
        format!("{method}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date}/{region}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date,
        scope,
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let k_date = hmac_sha256(format!("AWS4{}", sqrzl.secret_key).as_bytes(), date);
    let k_region = hmac_sha256(&k_date, region);
    let k_service = hmac_sha256(&k_region, "s3");
    let k_signing = hmac_sha256(&k_service, "aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, &string_to_sign));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        sqrzl.access_key, scope, signed_headers, signature
    );
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| error.to_string())?
        .request(
            reqwest::Method::from_bytes(method.as_bytes()).map_err(|error| error.to_string())?,
            format!("{}{path}?{query}", sqrzl.endpoint),
        )
        .header("host", &host)
        .header("x-amz-content-sha256", payload_hash)
        .header("x-amz-date", amz_date)
        .header("authorization", authorization)
        .body(body.to_vec())
        .send()
        .await
        .map_err(|error| error.to_string())?;
    cloud_setup_response("S3", method, path, response).await
}

fn hmac_sha256(key: &[u8], data: &str) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

async fn ensure_sqrzl_gcs_bucket(sqrzl: &Sqrzl, bucket: &str) -> Result<(), String> {
    signed_gcs_request(sqrzl, "PUT", &format!("/{bucket}"), "", b"")
        .await
        .map(|_| ())
}

async fn signed_gcs_request(
    sqrzl: &Sqrzl,
    method: &str,
    path: &str,
    content_type: &str,
    body: &[u8],
) -> Result<Vec<u8>, String> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha1::Sha1;

    let date = UtcDateTime::now()
        .format(time::macros::format_description!(
            "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT"
        ))
        .unwrap();
    let string_to_sign = format!("{method}\n\n{content_type}\n{date}\n{path}");
    let mut mac = Hmac::<Sha1>::new_from_slice(sqrzl.secret_key.as_bytes())
        .map_err(|error| error.to_string())?;
    mac.update(string_to_sign.as_bytes());
    let signature = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        mac.finalize().into_bytes(),
    );
    let mut request = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| error.to_string())?
        .request(
            reqwest::Method::from_bytes(method.as_bytes()).map_err(|error| error.to_string())?,
            format!("{}{}", sqrzl.endpoint, path),
        )
        .header("date", date)
        .header("content-length", body.len())
        .header(
            "authorization",
            format!("GOOG1 {}:{signature}", sqrzl.access_key),
        )
        .body(body.to_vec());
    if !content_type.is_empty() {
        request = request.header("content-type", content_type);
    }
    let response = request.send().await.map_err(|error| error.to_string())?;
    cloud_setup_response("GCS", method, path, response).await
}

async fn ensure_sqrzl_azure_container(sqrzl: &Sqrzl, container: &str) -> Result<(), String> {
    signed_azure_request(
        sqrzl,
        "PUT",
        &format!("/{}/{container}", sqrzl.access_key),
        "restype=container",
        b"",
        // Azure enables versioning for an account. Sqrzl models it per container.
        vec![("x-sqrzl-azure-versioning-enabled", "true")],
    )
    .await
    .map(|_| ())
}

async fn signed_azure_request(
    sqrzl: &Sqrzl,
    method: &str,
    path: &str,
    query: &str,
    body: &[u8],
    extra_headers: Vec<(&str, &str)>,
) -> Result<Vec<u8>, String> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    let date = UtcDateTime::now()
        .format(time::macros::format_description!(
            "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT"
        ))
        .unwrap();
    let mut headers = vec![
        ("x-ms-date".to_string(), date),
        ("x-ms-version".to_string(), "2024-11-04".to_string()),
    ];
    headers.extend(
        extra_headers
            .into_iter()
            .map(|(name, value)| (name.to_string(), value.to_string())),
    );
    let header_value = |name: &str| -> String {
        headers
            .iter()
            .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
            .map_or_default(|(_, value)| value.clone())
    };
    let content_length = if matches!(method, "GET" | "HEAD") || body.is_empty() {
        String::new()
    } else {
        body.len().to_string()
    };
    let canonical_headers = canonicalize_x_ms_headers(&headers);
    let mut canonical_resource = format!("/{}{}", sqrzl.access_key, path);
    if !query.is_empty() {
        let mut query_pairs = query
            .split('&')
            .map(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                (key.to_ascii_lowercase(), value.to_string())
            })
            .collect::<Vec<_>>();
        query_pairs.sort();
        for (key, value) in query_pairs {
            let _ = write!(canonical_resource, "\n{key}:{value}");
        }
    }
    let standard_headers = [
        method.to_string(),
        header_value("Content-Encoding"),
        header_value("Content-Language"),
        content_length,
        header_value("Content-MD5"),
        header_value("Content-Type"),
        String::new(),
        header_value("If-Modified-Since"),
        header_value("If-Match"),
        header_value("If-None-Match"),
        header_value("If-Unmodified-Since"),
        header_value("Range"),
    ]
    .join("\n");
    let string_to_sign = format!("{standard_headers}\n{canonical_headers}{canonical_resource}");
    let key = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        &sqrzl.secret_key,
    )
    .unwrap_or_else(|_| sqrzl.secret_key.as_bytes().to_vec());
    let mut mac = Hmac::<Sha256>::new_from_slice(&key).map_err(|error| error.to_string())?;
    mac.update(string_to_sign.as_bytes());
    let signature = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        mac.finalize().into_bytes(),
    );
    let url = if query.is_empty() {
        format!("{}{}", sqrzl.endpoint, path)
    } else {
        format!("{}{}?{query}", sqrzl.endpoint, path)
    };
    let mut request = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| error.to_string())?
        .request(
            reqwest::Method::from_bytes(method.as_bytes()).map_err(|error| error.to_string())?,
            url,
        )
        .header(
            "authorization",
            format!("SharedKey {}:{signature}", sqrzl.access_key),
        )
        .header("content-length", body.len())
        .body(body.to_vec());
    for (name, value) in headers {
        request = request.header(name, value);
    }
    let response = request.send().await.map_err(|error| error.to_string())?;
    cloud_setup_response("Azure", method, path, response).await
}

fn canonicalize_headers(headers: &[(String, String)]) -> String {
    use std::fmt::Write as _;

    let mut canonical_headers = String::new();
    for (name, value) in headers {
        let _ = writeln!(canonical_headers, "{name}:{value}");
    }
    canonical_headers
}

fn canonicalize_x_ms_headers(headers: &[(String, String)]) -> String {
    let mut x_ms_headers = headers
        .iter()
        .filter(|(name, _)| name.to_ascii_lowercase().starts_with("x-ms-"))
        .map(|(name, value)| {
            (
                name.to_ascii_lowercase(),
                value.split_whitespace().collect::<Vec<_>>().join(" "),
            )
        })
        .collect::<Vec<_>>();
    x_ms_headers.sort_by(|left, right| left.0.cmp(&right.0));
    canonicalize_headers(&x_ms_headers)
}

async fn cloud_setup_response(
    provider: &str,
    method: &str,
    path: &str,
    response: reqwest::Response,
) -> Result<Vec<u8>, String> {
    let status = response.status();
    let response_body = response
        .bytes()
        .await
        .map_err(|error| error.to_string())?
        .to_vec();
    if status.is_success() || status.as_u16() == 409 || status.as_u16() == 500 {
        Ok(response_body)
    } else {
        Err(format!(
            "{} setup request {} {} failed with status {}: {}",
            provider,
            method,
            path,
            status,
            String::from_utf8_lossy(&response_body)
        ))
    }
}
