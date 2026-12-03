//! Raindrop AI observability SDK for Rust (Beta).
//!
//! Track AI events, user signals, and OTLP-style traces.
//!
//! **Status: Beta.** The wire contract against the Raindrop ingestion API is stable and
//! continuously verified against the live backend, but the crate API may still change in
//! minor ways before `0.1.0`.
//!
//! # Quick start
//!
//! ```no_run
//! use raindrop::{AiEvent, Client};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client = Client::builder()
//!     .write_key("rk_...")
//!     .endpoint("https://api.raindrop.ai/v1/")
//!     .build()?;
//!
//! client
//!     .track_ai(AiEvent {
//!         user_id: "user-123".into(),
//!         event: "chat_message".into(),
//!         input: "What is the capital of France?".into(),
//!         output: "Paris".into(),
//!         model: "gpt-4o".into(),
//!         convo_id: "conv-123".into(),
//!         ..Default::default()
//!     })
//!     .await?;
//!
//! // Telemetry errors are safe to ignore: log them, don't fail on them.
//! if let Err(err) = client.close().await {
//!     eprintln!("raindrop: {err}");
//! }
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_debug_implementations)]

mod app_git;
mod buffer;
mod client;
mod credentials;
mod error;
mod events;
mod helpers;
mod http;
mod local_debugger;
mod otlp;
mod outbox;
mod project_id;
mod signals;
mod subagent;
mod trace_buffer;
mod traces;
mod users;
#[cfg(feature = "vercel")]
pub mod vercel;

pub use app_git::AppGitConfig;
pub use client::{Client, ClientBuilder};
pub use credentials::{ProviderError, WriteKeyFuture, WriteKeyProvider};
pub use error::{Error, Result};
pub use events::{
    AiEvent, Attachment, BeginOptions, Event, FinishOptions, Interaction, PatchOptions,
    ResumeOptions,
};
pub use local_debugger::{
    resolve_local_workshop_url, LocalWorkshopUrlConfig, DEFAULT_LOCAL_WORKSHOP_URL,
    LOCAL_DEBUGGER_ENV_VAR, WORKSHOP_ENV_VAR,
};
pub use otlp::{Attribute, AttributeValue, SpanStatusCode};
pub use signals::{Signal, SignalKind};
pub use subagent::{ResumeSubagentOptions, SubagentDispatch, SubagentOptions, HANDOFF_HEADER};
pub use traces::{
    with_tool, with_tool_async, LlmMessage, LlmOptions, LlmSpan, Span, SpanOptions, ToolOptions,
    ToolSpan, Tracer, TrackToolOptions,
};
pub use users::User;

/// Default Raindrop ingestion endpoint.
pub const DEFAULT_ENDPOINT: &str = "https://api.raindrop.ai/v1/";

/// SDK version, exposed for telemetry context.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub(crate) const DEFAULT_LIBRARY_NAME: &str = "raindrop-rust";
pub(crate) const DEFAULT_SERVICE_NAME: &str = "raindrop.rust-sdk";
pub(crate) const DEFAULT_EVENT_NAME: &str = "ai_generation";
