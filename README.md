# Raindrop Rust SDK (Beta)

The official Rust SDK for [Raindrop AI](https://raindrop.ai) — track AI events, collect user signals, and instrument LLM applications with OpenTelemetry-based tracing.

📖 **Full documentation:** [docs.raindrop.ai/sdk/rust](https://docs.raindrop.ai/sdk/rust). This README is the quick reference; the docs page is the canonical narrative tour.

> **Beta.** The crate is `0.0.11`. The wire contract against the Raindrop ingestion API is stable and verified end-to-end against the live backend on every push, but the crate API may still change in minor ways before `0.1.0`. We recommend pinning the git revision in your `Cargo.toml` and reviewing the [Known Limitations](#known-limitations) before using it in production.

## Installation

> The crate is not yet published to crates.io. Install via git for now:

```toml
[dependencies]
raindrop-ai = { git = "https://github.com/raindrop-ai/raindrop-rust", tag = "v0.0.11" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
serde_json = "1"
```

Track the latest tagged release at [github.com/raindrop-ai/raindrop-rust/releases](https://github.com/raindrop-ai/raindrop-rust/releases). For development against the bleeding edge, drop the `tag` field to follow `main`.

The Rust SDK requires **Rust 1.88+** (MSRV). It is `async`-first and uses `tokio`. Most fallible methods return `Result<_, Error>` — `track_ai`, `track_event`, `identify`, `track_signal`, the `Interaction` mutators (`set_input`, `set_property`, `set_properties`, `add_attachments`, `patch`, `finish`), and `Client::flush` / `Client::close`. Propagate errors with `?` as you would for any fallible call. The two constructors — `Client::begin(...).await` and `Client::resume_interaction(...)` / `resume_interaction_with(...)` — are **infallible**: they always return an `Interaction` (a no-op handle when the client is disabled), so don't put a `?` on those.

## Quick start

```rust
use raindrop::{AiEvent, Client};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder()
        .write_key(std::env::var("RAINDROP_WRITE_KEY").unwrap_or_default())
        .build()?;

    client.track_ai(AiEvent {
        user_id: "user-123".into(),
        event: "ai_generation".into(),
        input: "What is the capital of France?".into(),
        output: "Paris".into(),
        model: "gpt-4o".into(),
        ..Default::default()
    }).await?;

    // Telemetry errors are safe to ignore: log them, don't fail your program on them.
    if let Err(err) = client.close().await {
        eprintln!("raindrop: {err}");
    }
    Ok(())
}
```

## Interactions (begin → patch → finish)

For multi-stage interactions where the final response is not yet available:

```rust
use raindrop::{BeginOptions, FinishOptions};

let interaction = client.begin(BeginOptions {
    user_id: "user-123".into(),
    event: "chat_message".into(),
    input: "Hello!".into(),
    model: "gpt-4o".into(),
    ..Default::default()
}).await;

interaction.set_property("stage", "processing").await?;
interaction.finish(FinishOptions { output: "Hi there!".into(), ..Default::default() }).await?;
```

## Manual span instrumentation

Spans are first-class and **manual** — no callbacks required. You can build an arbitrarily deep
trace tree by passing the parent span via `SpanOptions::parent`:

```rust
use raindrop::{LlmMessage, LlmOptions, SpanOptions};

let parent = client.start_span(SpanOptions {
    name: "agent.run".into(),
    event_id: "evt_123".into(),
    ..Default::default()
});

let child = client.start_llm_span(
    "llm.call",
    LlmOptions {
        parent: Some(parent.clone()),
        model: "gpt-4o".into(),
        messages: vec![LlmMessage::user("What is the capital of France?")],
        ..Default::default()
    },
    "evt_123",
);

child.set_output("Paris");
child.set_token_usage("gpt-4o", /* input */ 47, /* output */ 11);
child.end();

// You can also end a span with an explicit time, e.g. when wrapping a call you've already made.
parent.end();
```

Use `LlmOptions::messages` when the provider call takes chat-style role/content messages.
`LlmMessage::system`, `LlmMessage::user`, and `LlmMessage::assistant` cover the common roles;
`LlmMessage::new(role, content)` handles provider-specific roles. If both `input` and `messages`
are set, `messages` wins. The dashboard stores the last user message as the span `input_payload`
and the full message array remains available to the frontend span renderer.

```rust
let llm = interaction.start_llm_span(
    "anthropic.messages",
    LlmOptions {
        provider: "anthropic".into(),
        model: "claude-sonnet-4-5".into(),
        ..Default::default()
    },
);

llm.set_messages([
    LlmMessage::system("You answer using the provided tool result."),
    LlmMessage::user("What is the weather in San Francisco?"),
    LlmMessage::assistant("I will call get_weather."),
    LlmMessage::user("The tool returned 67°F and windy."),
]);
llm.set_output("It is 67°F and windy in San Francisco.");
llm.end();
```

To attach a span to an in-flight interaction (so it inherits user/event/convo association
properties automatically):

```rust
let interaction = client.begin(BeginOptions {
    event_id: "evt_123".into(),
    user_id: "user-123".into(),
    ..Default::default()
}).await;

let span = interaction.start_span(SpanOptions {
    name: "rag.retrieve".into(),
    ..Default::default()
});
// ... do work ...
span.end();
```

Marking errors:

```rust
let span = client.start_span(SpanOptions { name: "ext.api".into(), event_id: "evt".into(), ..Default::default() });
match call_external_service().await {
    Ok(_) => span.end(),
    Err(err) => {
        span.set_error(err.to_string());
        span.end();
    }
}
```

### Optional callback-style helpers

If you prefer scoped instrumentation, use `with_span` (closure receives the span):

```rust
interaction.with_span::<_, _, _, std::io::Error>(
    SpanOptions { name: "summarize".into(), ..Default::default() },
    |span| async move {
        span.set_attributes([Attribute::string("phase", "draft")]);
        Ok::<_, std::io::Error>(())
    },
).await?;
```

## Tool spans

Tool calls have a dedicated wire format (`traceloop.span.kind=tool`) and helpers:

```rust
use raindrop::ToolOptions;
use serde_json::json;

let tool = interaction.start_tool_span("weather_lookup", ToolOptions {
    input: Some(json!({ "location": "San Francisco" })),
    ..Default::default()
});
tool.set_output(&json!({ "forecast": "sunny" }));
tool.end();
```

Or to retroactively log an already-completed call:

```rust
use raindrop::TrackToolOptions;
use std::time::Duration;

interaction.track_tool(TrackToolOptions {
    name: "coffee_search".into(),
    input: Some(json!({ "query": "best coffee" })),
    output: Some(json!({ "winner": "Ritual" })),
    duration: Some(Duration::from_millis(125)),
    ..Default::default()
});
```

For functional wrapping, use the free helper:

```rust
let result = raindrop::with_tool::<_, _, std::io::Error>(
    &interaction,
    "park_check",
    ToolOptions {
        input: Some(json!({ "location": "Dolores Park" })),
        ..Default::default()
    },
    || Ok(json!({ "recommendation": "yes" })),
)?;
```

## Standalone tracers

For background jobs that don't have an interaction id, use a `Tracer` with sticky association
properties merged into every span:

```rust
use std::collections::BTreeMap;
use serde_json::json;

let mut sticky = BTreeMap::new();
sticky.insert("job_id".into(), json!("batch-123"));
let tracer = client.tracer(sticky);

let span = tracer.start_span(SpanOptions { name: "embed".into(), ..Default::default() });
span.end();
```

## Signals and identify

```rust
use std::collections::BTreeMap;
use serde_json::json;
use raindrop::{Signal, SignalKind, User};

client.track_signal(Signal {
    event_id: "evt_123".into(),
    name: "thumbs_up".into(),
    kind: SignalKind::FEEDBACK.into(),  // also: DEFAULT, STANDARD, EDIT, AGENT, AGENT_INTERNAL
    sentiment: "POSITIVE".into(),
    comment: "Great answer".into(),
    ..Default::default()
}).await?;

client.identify(User {
    user_id: "user-123".into(),
    traits: BTreeMap::from([("plan".into(), json!("pro"))]),
}).await?;
```

The wire field is `signal_type` and the canonical accepted values are `default`,
`standard`, `feedback`, `edit`, `agent`, and `agent_internal` — typed constants
are exposed via the `SignalKind` re-export at the crate root.

## Span association properties (auto-propagated from interaction)

Every span started via `interaction.start_span(...)`, `interaction.start_llm_span(...)`, or `interaction.start_tool_span(...)`
automatically inherits the interaction's `user_id`, `convo_id`, and `event` as
`traceloop.association.properties.{user_id, convo_id, event}` attributes, so the dashboard
groups the span under the same user, conversation, and event as the parent. User-supplied
properties always take precedence:

```rust
let interaction = client.begin(BeginOptions {
    user_id: "user-123".into(),
    convo_id: "conv-456".into(),
    event: "agent_run".into(),
    ..Default::default()
}).await;

// This span carries `traceloop.association.properties.{user_id, convo_id, event}` automatically.
let span = interaction.start_span(SpanOptions { name: "step".into(), ..Default::default() });
span.end();
```

For standalone spans created via `client.start_span(...)`, set `operation_id` (e.g.
`"ai.workflow"`) or pass `properties` so the span has at least one of the attributes
accepted by the backend's ingestion filter (`ai.operationId`, `traceloop.span.kind`,
`traceloop.workflow.name`, `traceloop.association.properties.*`, or `gen_ai.*`). Spans
that don't pass that filter are silently dropped. Plain `client.start_span(...)` calls with
just `name` + `event_id` automatically emit `traceloop.association.properties.event_id` so
they pass.

## Attachments

Attachments are split by `role` into the dashboard's `inputAttachments[]` and
`outputAttachments[]`. The wire schema accepts four `kind` values: `"text"`, `"code"`,
`"image"`, `"iframe"`. (The dashboard's display schema only renders `text | image | iframe`
— `code` survives ingestion but is filtered from the visual attachments tab.)

```rust
use raindrop::Attachment;

let attachment = Attachment {
    kind: "image".into(),
    role: "input".into(),
    name: "screenshot.png".into(),
    value: "https://cdn.example/img.png".into(),
    // Optional: pre-assign an attachment_id so a follow-up `Signal { attachment_id }`
    // can reference it. If empty, the backend auto-assigns a UUID.
    attachment_id: "att-abc-123".into(),
    ..Default::default()
};
```

## Token usage

`Span::set_token_usage(model, input_tokens, output_tokens)` emits the canonical
OpenTelemetry GenAI semantic-convention attributes (`gen_ai.response.model`,
`gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`) so the Raindrop backend
correctly populates per-span and per-event token totals on the dashboard. Pass `0` for
either count or an empty `model` to omit the corresponding attribute.

## Detached sub-agents

Work launched from one event that reports as its own event (possibly in
another process or service) is linked by a carrier passed with the launch:

```rust
// Launcher: records a dispatch span and returns headers for the child.
let dispatch = interaction.subagent(raindrop::SubagentOptions {
    name: "researcher".into(),
    child_event_id: job_id.clone(), // optional; generated when empty
    ..Default::default()
});
enqueue_job(job_id, dispatch.headers);

// Child: its own event, whose spans link back to the launcher.
let run = client
    .resume_subagent(&headers, raindrop::ResumeSubagentOptions::default())
    .await;
// ... do the work, record spans via `run` ...
run.finish(raindrop::FinishOptions { output: answer, ..Default::default() }).await?;
```

## Payload size limits

As of `0.0.7`, text fields (AI input/output, tool span I/O, LLM span content)
are capped at **1,000,000 characters per field by default** and truncated with a
`...[truncated by raindrop]` marker (the marker fits within the cap). The cap
is enforced before (or during) serialization, so oversized payloads cost the
cap — not the payload — on your calling task, and large events land
truncated. The SDK applies no request size limit of its own: ingest decides
what it accepts and reports anything it rejects. Tune the cap via:

```rust
let client = raindrop::Client::builder()
    .write_key("rk_...")
    .max_text_field_chars(250_000)
    .build()?;
```

A stricter `OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT` env var (read once at
build time) is also honored. All outbound HTTP carries finite per-request
timeouts (even with a caller-injected `http_client`), and `flush()` and
`close()` share one 10s deadline (`flush_timeout`) so a dead network can never
wedge your process exit.

### Flush and close

`flush()` returns once everything queued before it was handed to Raindrop, or
when `flush_timeout` passes. Each request's timeout is clamped to what is left
of the deadline. When the deadline passes first:

- payloads that were never sent, or were waiting on a retry or a `Retry-After`
  pause, stay queued and go out on a later flush;
- a request cut off mid-flight is dropped rather than resent, since it may
  already have reached Raindrop;
- `flush()` logs a warning and returns `Err(Error::Undelivered { count, dropped })`.

That error is safe to ignore, and ignoring it changes nothing. Log it rather
than propagating it with `?`, so a slow network never fails your own work:

```rust
if let Err(err) = client.flush().await {
    eprintln!("raindrop: {err}");
}
```

A payload Raindrop rejected permanently (a 4xx other than 408 and 429) was
delivered: it is logged and dropped, but not reported as a flush error.

`close()` uses the same deadline, drops whatever is still unsent when it
passes (with a warning), and returns `Ok(())`.

## Vercel resource tokens

On Vercel, a Raindrop resource from the Marketplace can authenticate with short-lived resource tokens instead of `RAINDROP_WRITE_KEY`; a resource that accepts tokens only has no write key. Enable the `vercel` feature and hand the client an `IntegrationToken` (the Rust counterpart of `getIntegrationToken` in `@vercel/integrations`):

```toml
# Follows main until the next tagged release includes the feature.
raindrop-ai = { git = "https://github.com/raindrop-ai/raindrop-rust", tag = "v0.0.11", features = ["vercel"] }
```

```rust
use raindrop::vercel::IntegrationToken;

let tokens = IntegrationToken::new("raindrop");
let client = raindrop::Client::builder()
    .write_key_provider(tokens.clone())
    .build()?;

// In each request handler, before tracking: Vercel sends the deployment's
// OIDC token in the `x-vercel-oidc-token` header.
tokens.observe_headers(req.headers());
```

Tokens are minted with that OIDC token (or `VERCEL_OIDC_TOKEN`, which `vercel env pull` writes for local runs) and cached in memory until shortly before they expire. To fall back to the write key while Vercel can't issue a token for your team, pass a closure instead:

```rust
.project_id(std::env::var("RAINDROP_PROJECT_ID").unwrap_or_default())
.write_key_provider(move || {
    let tokens = tokens.clone();
    async move {
        match tokens.token().await {
            Ok(token) => Ok(token),
            Err(err) => std::env::var("RAINDROP_WRITE_KEY").map_err(|_| err),
        }
    }
})
```

Set `project_id` too: a token already names the resource's project, but the write key doesn't, so without it those events go to your organization's default project.

`write_key_provider` takes any async closure returning `Result<String, E>`, or a `WriteKeyProvider`. The credential is resolved before every request within the request timeout, a failure is retried like a network error, and it is never logged (keep credentials out of a provider's error text).

## Known Limitations

- **Nested Trace Spans:** The Rust SDK currently provides manual span instrumentation (`start_span`, `start_llm_span`, `start_tool_span`). It does not yet automatically hook into Rust LLM frameworks (like `async-openai` or `langchain-rust`) to produce nested trace spans automatically. You must create spans manually.
- **PII Redaction:** Automatic PII redaction (which is available in the Python SDK via `set_redact_pii` and the JS SDK via `redactPii`) is not yet implemented in the Rust SDK. If your application logs PII into events, redact at the call site or upstream of `track_ai` / `track_event`.

## Configuration

| Builder method           | Default                       | Description                                       |
| ------------------------ | ----------------------------- | ------------------------------------------------- |
| `write_key`              | `""`                          | Empty/missing key → SDK is disabled (no-op)       |
| `write_key_provider`     | —                             | Credential resolved per request, e.g. a Vercel resource token (see [Vercel resource tokens](#vercel-resource-tokens)) |
| `endpoint`               | `https://api.raindrop.ai/v1/` | Base URL                                          |
| `project_id`             | `None`                        | Route to a project via `X-Raindrop-Project-Id`    |
| `debug`                  | `false`                       | Verbose debug logging via `tracing`               |
| `partial_flush_interval` | `1s`                          | Periodic event flush. `0` disables periodic flush |
| `trace_flush_interval`   | `1s`                          | Periodic span flush. `0` disables periodic flush  |
| `trace_max_batch_size`   | `50`                          | Max spans per export request                      |
| `trace_max_queue_size`   | `5000`                        | Backpressure threshold for spans                  |
| `event_max_queue_size`   | `5000`                        | Max buffered event ids and queued sends           |
| `max_attempts`           | `3`                           | HTTP retries (1 = no retries)                     |
| `base_delay`             | `1s`                          | Backoff base (exponential, ±20% jitter)           |
| `jitter_fraction`        | `0.2`                         | Backoff jitter fraction (0.0–1.0)                 |
| `request_timeout`        | `30s`                         | Per-attempt bound on every cloud POST             |
| `flush_timeout`          | `10s`                         | The one `flush()` and `close()` deadline. `0` disables |
| `close_timeout`          | `flush_timeout`               | Overrides the `close()` deadline alone. `0` disables |
| `max_text_field_chars`   | `1_000_000`                   | Per-field cap on AI text content                  |
| `service_name`           | `raindrop.rust-sdk`           | OTLP `resource.service.name`                      |
| `library_name`           | `raindrop-rust`               | `$context.library.name`                           |
| `library_version`        | crate version                 | `$context.library.version`                        |
| `http_client`            | new `reqwest::Client`         | Bring your own connection-pooled HTTP client      |
| `local_workshop_url`     | auto-detected localhost       | Mirror cloud-bound posts to a local Workshop      |
| `disable_local_workshop` | —                             | Disable env/probe-based local Workshop mirroring  |
| `app_git`                | automatic                     | Configure application Git provenance              |
| `disable_app_git`        | —                             | Disable application Git provenance                 |

### Application Git provenance

Events and OTLP spans report the instrumented application's commit as
`raindrop.app.commit_sha`, with optional `raindrop.app.commit_dirty` and
`raindrop.app.branch`. This is application provenance; it does not reinterpret
the SDK's library version or OTLP `service.version`.

```rust
use raindrop::{AppGitConfig, Client};

let client = Client::builder()
    .write_key("rk_...")
    .app_git(
        AppGitConfig::new()
            .commit_sha("0123456789abcdef0123456789abcdef01234567")
            .commit_dirty(false)
            .branch("main"),
    )
    .build()?;
# Ok::<(), raindrop::Error>(())
```

Automatic local Git discovery is enabled by default, runs once per client in a
bounded background task, and uses the application's current directory. The
first operations may omit provenance while discovery is pending. Set
`source_directory` when the application source is elsewhere, opt into automatic
branch lookup with `detect_branch(true)`, disable only automatic sources with
`auto_detect(false)`, or disable all reporting with `disable_app_git()`.
Repository-selector and Git config-injection environment variables are removed
from the discovery subprocess only, so inherited observer-repository settings
cannot redirect `source_directory`; the application process environment is not
modified.

Explicit canonical event/span properties always win, including empty or
otherwise invalid values. Configuration takes precedence over
`RAINDROP_COMMIT_SHA`, `RAINDROP_COMMIT_DIRTY`, and `RAINDROP_BRANCH`.
`RAINDROP_GIT_SOURCE_DIRECTORY` selects the discovery directory,
`RAINDROP_GIT_DETECT_BRANCH=true` opts into branch discovery, and
`RAINDROP_GIT_AUTO_DETECT=false` disables automatic sources without disabling
explicit config or explicit Raindrop environment values. Automatically detected
SHAs must be full 40- or 64-character hexadecimal values; unavailable metadata
is omitted. A nonempty `source_directory` or `RAINDROP_GIT_SOURCE_DIRECTORY`
exclusively identifies the application repository: deployment and CI metadata
are not used if that selection is unavailable. Without a selected directory,
automatic precedence is deployment metadata, current-directory Git, then
contextual CI metadata. For interaction lifecycles, canonical application Git
properties are frozen per `event_id`; later raw canonical overrides persist
across pending flushes, resumed handles, and child spans until the terminal
event flush completes. If more than 10,000 operation ids are active at once and
the internal operation registry cannot retain a new id, existing operation
contexts are not evicted; unknown ids omit automatic application Git metadata
for the remainder of that client, while caller-supplied canonical properties
still pass through.

## Architecture

- **Send queue**: `track_event`, `track_ai`, `track_signal` and `identify` only queue; they never
  wait for the network. The queue (bounded by `event_max_queue_size`) is sent in batches of up to
  500 per request (`events/track`, `signals/track`) at `partial_flush_interval`, on `flush()`
  and on `close()`, both bounded by `flush_timeout`. Batches not sent before a `flush()` deadline
  stay queued; `close()` drops them.
- **Interactions**: per-event-id map with sticky state. Every update carries the event's start
  time. Patches with `is_pending=false` flush immediately; periodic ticker flushes pending patches
  at `partial_flush_interval`. A pending patch without a `user_id` is held (with a warning) until
  one is set; a finished event without one is dropped with a warning. Handles from
  `resume_interaction` / `resume_interaction_with` continue an event begun elsewhere (another
  process, for example) and send only the identity they were given.
- **Tracing**: bounded queue (`trace_max_queue_size`) with size-triggered (`trace_max_batch_size`)
  and time-triggered (`trace_flush_interval`) export. Spans are restored to the queue on transient
  failure.
- **HTTP**: retry on `408`, `429` and `5xx`; `Retry-After` is honored up to 30s, and a `429` or
  `503` with `Retry-After` pauses all sends to that endpoint for that long. Other `4xx` responses
  are permanent: the data is dropped with a warning. Exponential backoff with ±20% jitter by
  default. Items ingest reports as `rejected` (or `warnings` about) in a successful response are
  logged as warnings.
- **Crash protection**: every public method returns `Result` or is infallible. Telemetry calls
  never panic; serialization failures fall back to `String`/empty representations.

## Testing

The unit and integration test suite is built around `wiremock` and validates
the wire payload shape end-to-end. Run it locally with:

```bash
cargo test
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo doc --no-deps
```

CI runs the full matrix on every push: `cargo test`, `cargo clippy`, `cargo fmt`,
`cargo doc` (with warnings as errors), MSRV (`1.88`), and feature combinations
(`rustls-tls`, `native-tls`).

### End-to-end tests against a live backend

`tests/e2e.rs` exercises `track_ai`, interactions, tool spans, signals, and
identify against a real Raindrop ingestion endpoint and verifies the data lands
on the dashboard. They are skipped automatically when the required environment
variables are not set, so they are safe to leave enabled in `cargo test`. To
opt in:

```bash
RAINDROP_WRITE_KEY=rk_... \
RAINDROP_DASHBOARD_TOKEN=eyJ... \
cargo test --test e2e
```

Optional overrides: `RAINDROP_ENDPOINT` (ingestion API base URL),
`RAINDROP_BACKEND_URL` (dashboard TRPC base URL).

## License

MIT
