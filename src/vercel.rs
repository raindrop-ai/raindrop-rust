//! Short-lived Vercel resource tokens, for Rust functions on Vercel whose
//! Raindrop resource accepts tokens (the Rust counterpart of
//! `getIntegrationToken` in `@vercel/integrations`).
//!
//! ```no_run
//! use raindrop::vercel::IntegrationToken;
//!
//! # fn run() -> raindrop::Result<()> {
//! let tokens = IntegrationToken::new("raindrop");
//! let client = raindrop::Client::builder()
//!     .write_key_provider(tokens.clone())
//!     .build()?;
//!
//! // In each request handler, before tracking:
//! // tokens.observe_headers(req.headers());
//! # Ok(())
//! # }
//! ```
//!
//! A token is minted with the deployment's OIDC token, which Vercel sends on
//! every request in the `x-vercel-oidc-token` header. Hand it over with
//! [`IntegrationToken::observe_headers`] or [`IntegrationToken::set_oidc_token`].
//! Without one, `VERCEL_OIDC_TOKEN_FILE` and then `VERCEL_OIDC_TOKEN` are read
//! (`vercel env pull` writes the latter for local runs).
//!
//! Tokens are cached in memory: a cached token is returned until 2 minutes
//! before it expires, refreshed in the background until 1 minute before, and
//! after that callers wait for a new one. Concurrent callers share one
//! request, and failures are not cached.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};

use reqwest::header::{HeaderMap, ACCEPT, CONTENT_TYPE, USER_AGENT};
use serde_json::Value;

use crate::credentials::{WriteKeyFuture, WriteKeyProvider};

const API_BASE_URL: &str = "https://api.vercel.com/v1";
const OIDC_HEADER: &str = "x-vercel-oidc-token";
const REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(60);
const BACKGROUND_REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(120);
const MINT_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a resource token could not be minted.
///
/// `code` is Vercel's error code when its API returned one (for example
/// `not_found`, `forbidden`, `invalid_resource`, `invalid_role`,
/// `ambiguous_resource`, `resource_oidc_not_enabled`), `request_failed` for any
/// other failed request, and `missing_oidc_token` when no OIDC token is
/// available.
#[derive(Debug, Clone)]
pub struct IntegrationTokenError {
    status: Option<u16>,
    code: String,
    message: String,
}

impl IntegrationTokenError {
    fn new(status: Option<u16>, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
        }
    }

    /// HTTP status of Vercel's answer, if there was one.
    pub fn status(&self) -> Option<u16> {
        self.status
    }

    /// Error code, as described on the type.
    pub fn code(&self) -> &str {
        &self.code
    }

    /// Human-readable message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for IntegrationTokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "vercel integration token: {}: {}",
            self.code, self.message
        )
    }
}

impl std::error::Error for IntegrationTokenError {}

/// Builder for [`IntegrationToken`].
#[derive(Debug, Clone)]
pub struct IntegrationTokenBuilder {
    resource: String,
    role: Option<String>,
    team_id: Option<String>,
    api_base_url: String,
    http: Option<reqwest::Client>,
}

impl IntegrationTokenBuilder {
    /// Request a token for this role of the resource.
    pub fn role(mut self, role: impl Into<String>) -> Self {
        self.role = Some(role.into());
        self
    }

    /// Mint for this team.
    pub fn team_id(mut self, team_id: impl Into<String>) -> Self {
        self.team_id = Some(team_id.into());
        self
    }

    /// Vercel API base URL. Defaults to `https://api.vercel.com/v1`; meant for
    /// tests and proxies.
    pub fn api_base_url(mut self, url: impl Into<String>) -> Self {
        self.api_base_url = url.into().trim_end_matches('/').to_string();
        self
    }

    /// HTTP client to mint with. Each mint request times out after 10 seconds.
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }

    /// Build the [`IntegrationToken`].
    pub fn build(self) -> IntegrationToken {
        IntegrationToken {
            inner: Arc::new(Inner {
                resource: self.resource,
                role: self.role,
                team_id: self.team_id,
                api_base_url: self.api_base_url,
                http: self.http.map(OnceLock::from).unwrap_or_default(),
                oidc_token: StdMutex::new(None),
                cached: StdMutex::new(None),
                mint_lock: tokio::sync::Mutex::new(()),
                mints: AtomicU64::new(0),
                last_mint: StdMutex::new(None),
                refreshing: AtomicBool::new(false),
            }),
        }
    }
}

/// Mints and caches short-lived tokens for one Vercel resource. Cheap to
/// clone; clones share the cache. See the [module docs](self).
#[derive(Clone)]
pub struct IntegrationToken {
    inner: Arc<Inner>,
}

struct Inner {
    resource: String,
    role: Option<String>,
    team_id: Option<String>,
    api_base_url: String,
    /// Built on first use, so building an `IntegrationToken` can't fail.
    http: OnceLock<reqwest::Client>,
    oidc_token: StdMutex<Option<String>>,
    cached: StdMutex<Option<Cached>>,
    mint_lock: tokio::sync::Mutex<()>,
    /// Finished mints, so callers that waited on one share its result.
    mints: AtomicU64,
    last_mint: StdMutex<Option<Result<String, IntegrationTokenError>>>,
    refreshing: AtomicBool,
}

#[derive(Clone)]
struct Cached {
    token: String,
    expires_at: Instant,
}

impl fmt::Debug for IntegrationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IntegrationToken")
            .field("resource", &self.inner.resource)
            .finish_non_exhaustive()
    }
}

impl IntegrationToken {
    /// Tokens for `resource`: the product's integration token alias (for
    /// example `"raindrop"`), `alias/PREFIX` for a project connection with an
    /// environment variable prefix, or a resource id.
    pub fn new(resource: impl Into<String>) -> Self {
        Self::builder(resource).build()
    }

    /// A builder, for a role, a team or a custom HTTP client.
    pub fn builder(resource: impl Into<String>) -> IntegrationTokenBuilder {
        IntegrationTokenBuilder {
            resource: resource.into(),
            role: None,
            team_id: None,
            api_base_url: API_BASE_URL.to_string(),
            http: None,
        }
    }

    /// Take the deployment's OIDC token from a request's `x-vercel-oidc-token`
    /// header. A request without one clears the stored token, so the
    /// environment is used again.
    pub fn observe_headers(&self, headers: &HeaderMap) {
        match headers
            .get(OIDC_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            Some(token) => self.set_oidc_token(token),
            None => *lock(&self.inner.oidc_token) = None,
        }
    }

    /// Set the deployment's OIDC token used to mint. The latest one wins.
    pub fn set_oidc_token(&self, token: impl Into<String>) {
        let token = token.into().trim().to_string();
        if token.is_empty() {
            return;
        }
        *lock(&self.inner.oidc_token) = Some(token);
    }

    /// A resource token, from the cache when it is fresh.
    pub async fn token(&self) -> Result<String, IntegrationTokenError> {
        if self.inner.resource.is_empty() {
            return Err(IntegrationTokenError::new(
                None,
                "invalid_resource",
                "`resource` is required.",
            ));
        }
        if let Some(cached) = self.inner.cached() {
            let remaining = cached.expires_at.saturating_duration_since(Instant::now());
            if remaining > BACKGROUND_REFRESH_BEFORE_EXPIRY {
                return Ok(cached.token);
            }
            if remaining > REFRESH_BEFORE_EXPIRY {
                self.refresh_in_background();
                return Ok(cached.token);
            }
        }
        let seen = self.inner.mints.load(Ordering::Acquire);
        let _mint = self.inner.mint_lock.lock().await;
        // A mint finished while this caller waited: share its result, success
        // or failure, like concurrent callers of `getIntegrationToken`.
        if self.inner.mints.load(Ordering::Acquire) != seen {
            match lock(&self.inner.last_mint).clone() {
                Some(Err(err)) => return Err(err),
                // Unless the token expired while this caller was suspended.
                Some(Ok(token)) => match self.inner.cached() {
                    Some(c) if c.token == token && c.expires_at <= Instant::now() => {}
                    _ => return Ok(token),
                },
                None => {}
            }
        }
        if let Some(cached) = self.inner.cached() {
            if cached.expires_at.saturating_duration_since(Instant::now()) > REFRESH_BEFORE_EXPIRY {
                return Ok(cached.token);
            }
        }
        self.inner.mint_and_record().await
    }

    fn refresh_in_background(&self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.inner.refreshing.swap(true, Ordering::AcqRel) {
            return;
        }
        // Clears the flag even if the task is dropped, before or after its
        // first poll, or panics.
        let refreshing = RefreshingGuard(Arc::clone(&self.inner));
        runtime.spawn(async move {
            let inner = &refreshing.0;
            let _mint = inner.mint_lock.lock().await;
            let fresh = inner.cached().is_some_and(|c| {
                c.expires_at.saturating_duration_since(Instant::now())
                    > BACKGROUND_REFRESH_BEFORE_EXPIRY
            });
            if !fresh {
                if let Err(err) = inner.mint_and_record().await {
                    tracing::debug!(
                        code = err.code(),
                        "raindrop: background token refresh failed"
                    );
                }
            }
        });
    }
}

struct RefreshingGuard(Arc<Inner>);

impl Drop for RefreshingGuard {
    fn drop(&mut self) {
        self.0.refreshing.store(false, Ordering::Release);
    }
}

impl WriteKeyProvider for IntegrationToken {
    fn write_key(&self) -> WriteKeyFuture<'_> {
        Box::pin(async move { self.token().await.map_err(Into::into) })
    }
}

impl Inner {
    fn cached(&self) -> Option<Cached> {
        lock(&self.cached).clone()
    }

    /// Mint, then publish the result to callers waiting on `mint_lock`. The
    /// caller holds `mint_lock`.
    async fn mint_and_record(&self) -> Result<String, IntegrationTokenError> {
        let result = self.mint().await;
        *lock(&self.last_mint) = Some(result.clone());
        self.mints.fetch_add(1, Ordering::AcqRel);
        result
    }

    fn http(&self) -> Result<reqwest::Client, IntegrationTokenError> {
        if let Some(http) = self.http.get() {
            return Ok(http.clone());
        }
        let http = reqwest::Client::builder().build().map_err(|err| {
            IntegrationTokenError::new(
                None,
                "request_failed",
                format!("Could not build an HTTP client: {err}"),
            )
        })?;
        Ok(self.http.get_or_init(|| http).clone())
    }

    async fn oidc_token(&self) -> Result<String, IntegrationTokenError> {
        if let Some(token) = lock(&self.oidc_token).clone() {
            return Ok(token);
        }
        if let Ok(path) = std::env::var("VERCEL_OIDC_TOKEN_FILE") {
            if !path.is_empty() {
                // Off the runtime thread, so a stalled filesystem can't block
                // the caller's timeout.
                let file = path.clone();
                let read = tokio::task::spawn_blocking(move || std::fs::read_to_string(file))
                    .await
                    .unwrap_or_else(|err| Err(std::io::Error::other(err)));
                let token = read.map_err(|err| {
                    IntegrationTokenError::new(
                        None,
                        "missing_oidc_token",
                        format!("Could not read the Vercel OIDC token file {path}: {err}"),
                    )
                })?;
                let token = token.trim();
                if token.is_empty() {
                    return Err(IntegrationTokenError::new(
                        None,
                        "missing_oidc_token",
                        format!("The Vercel OIDC token file is empty: {path}"),
                    ));
                }
                return Ok(token.to_string());
            }
        }
        match std::env::var("VERCEL_OIDC_TOKEN") {
            Ok(token) if !token.trim().is_empty() => Ok(token.trim().to_string()),
            _ => Err(IntegrationTokenError::new(
                None,
                "missing_oidc_token",
                "No Vercel OIDC token: pass the request's `x-vercel-oidc-token` header with \
                 `observe_headers`, or set VERCEL_OIDC_TOKEN (for example with `vercel env pull`).",
            )),
        }
    }

    fn url(&self) -> String {
        let mut url = format!(
            "{}/integrations/resources/{}/token",
            self.api_base_url,
            encode_component(&self.resource)
        );
        let mut params = Vec::new();
        if let Some(role) = self.role.as_deref().filter(|r| !r.is_empty()) {
            params.push(format!("role={}", encode_component(role)));
        }
        if let Some(team_id) = self.team_id.as_deref().filter(|t| !t.is_empty()) {
            params.push(format!("teamId={}", encode_component(team_id)));
        }
        if !params.is_empty() {
            url.push('?');
            url.push_str(&params.join("&"));
        }
        url
    }

    /// Mint a token and cache it. The caller holds `mint_lock`.
    async fn mint(&self) -> Result<String, IntegrationTokenError> {
        let oidc_token = self.oidc_token().await?;
        let http = self.http()?;
        let requested_at = Instant::now();
        let response = http
            .post(self.url())
            .header(ACCEPT, "application/json")
            .bearer_auth(&oidc_token)
            .header(CONTENT_TYPE, "application/json")
            .header(USER_AGENT, format!("raindrop-rust/{}", crate::VERSION))
            .timeout(MINT_TIMEOUT)
            .send()
            .await
            .map_err(|err| {
                IntegrationTokenError::new(
                    None,
                    "request_failed",
                    format!("Integration token request failed: {}", err.without_url()),
                )
            })?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            let mut err = api_error(status, &body);
            // Never echo the OIDC token, even if Vercel or a proxy quotes it.
            err.code = err.code.replace(&oidc_token, "<redacted>");
            err.message = err.message.replace(&oidc_token, "<redacted>");
            return Err(err);
        }
        let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
        let token = parsed
            .get("token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                IntegrationTokenError::new(
                    Some(status.as_u16()),
                    "request_failed",
                    "Integration token response has no token",
                )
            })?
            .to_string();
        let expires_in = parsed
            .get("expiresIn")
            .and_then(Value::as_f64)
            .filter(|s| s.is_finite() && *s > 0.0);
        *lock(&self.cached) = expires_in.map(|seconds| Cached {
            token: token.clone(),
            expires_at: requested_at + Duration::from_secs_f64(seconds),
        });
        Ok(token)
    }
}

fn api_error(status: reqwest::StatusCode, body: &str) -> IntegrationTokenError {
    let fallback = format!(
        "Integration token request failed with {} {}",
        status.as_u16(),
        status.canonical_reason().unwrap_or("")
    )
    .trim_end()
    .to_string();
    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    match parsed.get("error").filter(|e| e.is_object()) {
        Some(error) => IntegrationTokenError::new(
            Some(status.as_u16()),
            error
                .get("code")
                .and_then(Value::as_str)
                .unwrap_or("request_failed"),
            error
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or(fallback),
        ),
        None => IntegrationTokenError::new(Some(status.as_u16()), "request_failed", fallback),
    }
}

/// `encodeURIComponent`: everything but `A-Z a-z 0-9 - _ . ! ~ * ' ( )` is
/// percent-encoded as UTF-8.
fn encode_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn lock<T>(mutex: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[cfg(test)]
mod tests {
    use super::encode_component;

    #[test]
    fn encodes_like_encode_uri_component() {
        assert_eq!(encode_component("raindrop"), "raindrop");
        assert_eq!(encode_component("raindrop/STAGING"), "raindrop%2FSTAGING");
        assert_eq!(encode_component("a b&c=é"), "a%20b%26c%3D%C3%A9");
        assert_eq!(encode_component("-_.!~*'()"), "-_.!~*'()");
    }
}
