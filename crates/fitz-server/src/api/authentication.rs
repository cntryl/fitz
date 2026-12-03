//! Transport-edge JWT verification and JWKS retrieval orchestration.

use crate::auth::{AuthClaimsConfig, AuthConfig, JwksIssuerConfig, RawClaims, VerifiedJwt};

pub(crate) async fn jwt_cpu<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    static SLOTS: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>> =
        std::sync::OnceLock::new();
    let slots = SLOTS.get_or_init(|| {
        let cpus = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        std::sync::Arc::new(tokio::sync::Semaphore::new(cpus.min(8)))
    });
    jwt_cpu_with_slots(slots.clone(), work).await
}

async fn jwt_cpu_with_slots<T: Send + 'static>(
    slots: std::sync::Arc<tokio::sync::Semaphore>,
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    let permit = slots
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| "JWT worker budget closed".to_string())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|error| format!("JWT worker failed: {error}"))?
}

pub(crate) async fn verified_jwt_using_jwks_with_claims_config(
    compact: &str,
    issuer: &JwksIssuerConfig,
    audiences: &[String],
    claims_config: &AuthClaimsConfig,
) -> Result<VerifiedJwt, String> {
    super::jwks::ensure_jwks_cached(&issuer.jwks_url)
        .await
        .map_err(|error| format!("failed to ensure jwks: {error}"))?;
    let token = compact.to_owned();
    let header = jwt_cpu(move || {
        jsonwebtoken::decode_header(&token).map_err(|error| format!("invalid jwt header: {error}"))
    })
    .await?;
    let kid = header.kid.as_deref().unwrap_or("");
    if super::jwks::get_decoding_key_from_cache(&issuer.jwks_url, kid).is_none() {
        super::jwks::refresh_jwks_for_missing_kid(&issuer.jwks_url, kid)
            .await
            .map_err(|error| format!("failed to fetch jwks: {error}"))?;
    }
    let key = super::jwks::get_decoding_key_from_cache(&issuer.jwks_url, kid)
        .ok_or_else(|| "no matching key in jwks".to_string())?;
    let mut validation = jsonwebtoken::Validation::new(header.alg);
    validation.validate_aud = false;
    validation.validate_exp = false;
    validation.validate_nbf = false;
    let compact = compact.to_owned();
    let issuer = issuer.issuer.clone();
    let audiences = audiences.to_vec();
    let claims_config = claims_config.clone();
    jwt_cpu(move || {
        let token_data = jsonwebtoken::decode::<serde_json::Value>(&compact, &key, &validation)
            .map_err(|error| format!("signature verification failed: {error}"))?;
        let raw_claims: RawClaims = serde_json::from_value(token_data.claims)
            .map_err(|error| format!("json parse error: {error}"))?;
        crate::auth::verified_session_claims(
            raw_claims,
            &[issuer.as_str()],
            &audiences,
            &claims_config,
        )
    })
    .await
}

pub(crate) async fn verified_jwt_with_raw_claims(
    compact: &str,
    auth_config: &AuthConfig,
    claims_config: &AuthClaimsConfig,
    raw_claims: RawClaims,
) -> Result<VerifiedJwt, String> {
    match auth_config {
        AuthConfig::Disabled => Err("authentication is disabled".to_string()),
        AuthConfig::Invalid(reason) => Err(format!("authentication is misconfigured: {reason}")),
        AuthConfig::Hmac(config) => {
            if !raw_claims.iss.trim().is_empty() {
                return Err("issuer-based tokens are not allowed in HMAC mode".to_string());
            }
            let compact = compact.to_owned();
            let secret = config.secret.clone();
            let audiences = auth_config.audiences().to_vec();
            let claims_config = claims_config.clone();
            jwt_cpu(move || {
                let claims_value =
                    crate::auth::verify_jwt_with_hmac_secret(&compact, secret.as_bytes())?;
                let verified_raw: RawClaims = serde_json::from_value(claims_value)
                    .map_err(|error| format!("json parse error: {error}"))?;
                crate::auth::verified_session_claims(verified_raw, &[], &audiences, &claims_config)
            })
            .await
        }
        AuthConfig::Jwks(_) => {
            let issuer = auth_config
                .find_issuer(&raw_claims.iss)
                .ok_or_else(|| "issuer not allowed".to_string())?;
            verified_jwt_using_jwks_with_claims_config(
                compact,
                issuer,
                auth_config.audiences(),
                claims_config,
            )
            .await
        }
    }
}

#[cfg(test)]
pub(crate) async fn verified_jwt_with_claims_config(
    compact: &str,
    auth_config: &AuthConfig,
    claims_config: &AuthClaimsConfig,
) -> Result<VerifiedJwt, String> {
    let raw = crate::auth::parse_jwt_noverify(compact)?;
    verified_jwt_with_raw_claims(compact, auth_config, claims_config, raw).await
}

#[cfg(test)]
pub(crate) async fn permissions_from_verified_jwt(
    compact: &str,
    auth_config: &AuthConfig,
) -> Result<
    (
        crate::session::permissions::SessionPermissions,
        crate::auth::Claims,
    ),
    String,
> {
    let verified =
        verified_jwt_with_claims_config(compact, auth_config, &AuthClaimsConfig::default()).await?;
    Ok((verified.permissions, verified.claims))
}

#[cfg(test)]
pub(crate) async fn permissions_from_jwt_using_jwks(
    compact: &str,
    issuer: &JwksIssuerConfig,
    audiences: &[String],
) -> Result<
    (
        crate::session::permissions::SessionPermissions,
        crate::auth::Claims,
    ),
    String,
> {
    let verified = verified_jwt_using_jwks_with_claims_config(
        compact,
        issuer,
        audiences,
        &AuthClaimsConfig::default(),
    )
    .await?;
    Ok((verified.permissions, verified.claims))
}

#[cfg(test)]
mod worker_tests {
    use super::*;

    #[tokio::test]
    async fn should_hold_jwt_worker_permit_after_waiter_cancellation() {
        // Arrange
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(jwt_cpu_with_slots(slots.clone(), move || {
            let _ = started_tx.send(());
            release_rx.recv().unwrap();
            Ok(())
        }));
        started_rx.await.unwrap();

        // Act
        task.abort();
        let held_after_abort = slots.available_permits();
        release_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while slots.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Assert
        assert_eq!(held_after_abort, 0);
        assert_eq!(slots.available_permits(), 1);
    }
}
