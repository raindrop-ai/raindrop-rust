use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Error a [`WriteKeyProvider`] returns when it has no credential to give.
pub type ProviderError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Future returned by [`WriteKeyProvider::write_key`].
pub type WriteKeyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<String, ProviderError>> + Send + 'a>>;

/// Supplies the credential sent as `Authorization: Bearer <credential>` on
/// each request to Raindrop, for credentials that change over time, such as
/// short-lived Vercel resource tokens.
///
/// The SDK asks for a credential before every attempt and keeps nothing
/// itself, so any caching belongs to the provider. The lookup shares the
/// attempt's `request_timeout`, and a failure or timeout is retried like a
/// network error. The timeout can only interrupt a provider that yields, so
/// don't block the thread inside one (use `tokio::task::spawn_blocking`). The credential is never logged, but a provider's error text
/// is, so keep credentials out of it.
///
/// Implemented for async closures returning `Result<String, E>`, and for
/// `raindrop::vercel::IntegrationToken` with the `vercel` feature.
pub trait WriteKeyProvider: Send + Sync + 'static {
    /// Return the credential for the next request.
    fn write_key(&self) -> WriteKeyFuture<'_>;
}

impl<F, Fut, E> WriteKeyProvider for F
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<String, E>> + Send + 'static,
    E: Into<ProviderError>,
{
    fn write_key(&self) -> WriteKeyFuture<'_> {
        let fut = self();
        Box::pin(async move { fut.await.map_err(Into::into) })
    }
}

/// How the transport authenticates.
#[derive(Clone)]
pub(crate) enum Credential {
    /// A static write key. Empty means no cloud sending.
    Static(String),
    /// Resolved before each attempt.
    Provider(Arc<dyn WriteKeyProvider>),
}

impl Credential {
    /// Whether the client sends to the cloud at all.
    pub(crate) fn is_configured(&self) -> bool {
        match self {
            Credential::Static(key) => !key.is_empty(),
            Credential::Provider(_) => true,
        }
    }

    /// The static key, if any; providers are not called for the local mirror.
    pub(crate) fn static_key(&self) -> Option<&str> {
        match self {
            Credential::Static(key) if !key.is_empty() => Some(key),
            _ => None,
        }
    }
}

impl Default for Credential {
    fn default() -> Self {
        Credential::Static(String::new())
    }
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Credential::Static(key) if key.is_empty() => f.write_str("None"),
            Credential::Static(_) => f.write_str("Static(<redacted>)"),
            Credential::Provider(_) => f.write_str("Provider"),
        }
    }
}
