//! Fabric inference client and opt-in loopback OpenAI-compatible HTTP proxy for App Nodes.
//!
//! App Nodes can consume cluster inference in two equivalent ways:
//! 1. Native typed methods on [`InferenceClient`] (`list_models`, `chat_completions`, `embeddings`).
//! 2. Opt-in loopback OpenAI proxy (`LocalOpenAiProxy::start(...)`) bound to `127.0.0.1:0`
//!    (zero port `52415` conflicts), exposing `base_url()` (`http://127.0.0.1:<port>/v1`)
//!    for any standard OpenAI SDK (`openai`, Vercel AI SDK, LangChain, Axum, etc.) with
//!    full zero-buffering SSE streaming passthrough.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use futures::TryStreamExt;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

/// Resolves ordered candidate Skulk API base URLs (e.g. `http://192.168.0.10:52415`).
pub type ApiEndpointResolver = Arc<dyn Fn() -> Vec<String> + Send + Sync>;

/// Native inference client targeting healthy `api_available=true` Skulk cluster peers.
#[derive(Clone)]
pub struct InferenceClient {
    http: reqwest::Client,
    resolver: ApiEndpointResolver,
    explicit_endpoints: Arc<RwLock<Vec<String>>>,
}

impl InferenceClient {
    /// Create a new inference client backed by live cluster discovery plus optional explicit URLs.
    pub fn new(resolver: ApiEndpointResolver, explicit_endpoints: Vec<String>) -> Self {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(8)
            .build()
            .unwrap_or_default();
        Self {
            http,
            resolver,
            explicit_endpoints: Arc::new(RwLock::new(
                explicit_endpoints
                    .into_iter()
                    .map(|u| u.trim_end_matches('/').to_string())
                    .filter(|u| !u.is_empty())
                    .collect(),
            )),
        }
    }

    /// Return ordered candidate Skulk API base URLs (explicit overrides first, then discovered).
    pub async fn candidate_base_urls(&self) -> Vec<String> {
        let mut urls = self.explicit_endpoints.read().await.clone();
        for discovered in (self.resolver)() {
            let normalized = discovered.trim_end_matches('/').to_string();
            if !normalized.is_empty() && !urls.contains(&normalized) {
                urls.push(normalized);
            }
        }
        urls
    }

    /// List models served by the Skulk cluster (`GET /v1/models`).
    pub async fn list_models(&self) -> Result<Value, String> {
        self.get_json("/v1/models").await
    }

    /// Run a non-streaming OpenAI-compatible chat completion (`POST /v1/chat/completions`).
    pub async fn chat_completions(&self, body: &Value) -> Result<Value, String> {
        self.post_json("/v1/chat/completions", body).await
    }

    /// Generate embeddings (`POST /v1/embeddings`).
    pub async fn embeddings(&self, body: &Value) -> Result<Value, String> {
        self.post_json("/v1/embeddings", body).await
    }

    async fn get_json(&self, path: &str) -> Result<Value, String> {
        let candidates = self.candidate_base_urls().await;
        if candidates.is_empty() {
            return Err("no reachable Skulk API peer discovered on the fabric".into());
        }
        let mut last_err = String::new();
        for base in candidates {
            let url = format!("{base}{path}");
            match self.http.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    return resp
                        .json::<Value>()
                        .await
                        .map_err(|e| format!("invalid JSON from {url}: {e}"));
                }
                Ok(resp) => {
                    last_err = format!("{url} returned HTTP {}", resp.status());
                }
                Err(err) => {
                    last_err = format!("{url} request failed: {err}");
                }
            }
        }
        Err(last_err)
    }

    async fn post_json(&self, path: &str, body: &Value) -> Result<Value, String> {
        let candidates = self.candidate_base_urls().await;
        if candidates.is_empty() {
            return Err("no reachable Skulk API peer discovered on the fabric".into());
        }
        let mut last_err = String::new();
        for base in candidates {
            let url = format!("{base}{path}");
            match self.http.post(&url).json(body).send().await {
                Ok(resp) if resp.status().is_success() => {
                    return resp
                        .json::<Value>()
                        .await
                        .map_err(|e| format!("invalid JSON from {url}: {e}"));
                }
                Ok(resp) => {
                    let status = resp.status();
                    let text = resp.text().await.unwrap_or_default();
                    last_err = format!("{url} returned HTTP {status}: {text}");
                }
                Err(err) => {
                    last_err = format!("{url} request failed: {err}");
                }
            }
        }
        Err(last_err)
    }
}

/// Opt-in loopback OpenAI-compatible HTTP proxy bound to `127.0.0.1:<port>`.
///
/// Forwards `/v1/*` requests (including streaming SSE chat completions) to
/// healthy Skulk API peers on the cluster so any OpenAI SDK works out of the box.
pub struct LocalOpenAiProxy {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl LocalOpenAiProxy {
    /// Start the loopback proxy on `127.0.0.1:<port>` (`port = 0` picks an ephemeral port).
    pub async fn start(client: InferenceClient, port: u16) -> Result<Self, String> {
        let listener = TcpListener::bind(("127.0.0.1", port))
            .await
            .map_err(|e| format!("failed to bind loopback OpenAI proxy: {e}"))?;
        let addr = listener
            .local_addr()
            .map_err(|e| format!("failed to read proxy local address: {e}"))?;

        let app = Router::new()
            .route("/v1/{*rest}", any(proxy_v1_handler))
            .route("/health", any(|| async { StatusCode::OK }))
            .with_state(client);

        info!(
            local_openai_base_url = %format!("http://{addr}/v1"),
            "started loopback OpenAI-compatible fabric proxy"
        );

        let task = tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, app).await {
                warn!(error = %err, "loopback OpenAI proxy exited with error");
            }
        });

        Ok(Self { addr, task })
    }

    /// Return the OpenAI SDK base URL (e.g. `http://127.0.0.1:54321/v1`).
    pub fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    /// Return the bound loopback socket address.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop the loopback HTTP proxy.
    pub fn shutdown(self) {
        self.task.abort();
    }
}

async fn proxy_v1_handler(
    State(client): State<InferenceClient>,
    request: Request,
) -> Response {
    let candidates = client.candidate_base_urls().await;
    if candidates.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "no reachable Skulk API peer discovered on the fabric",
        )
            .into_response();
    }

    let method = request.method().clone();
    let path_and_query = request
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/v1/models".to_string());
    let headers = request.headers().clone();

    let body_bytes = match axum::body::to_bytes(request.into_body(), 16 * 1024 * 1024).await {
        Ok(b) => b,
        Err(err) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("request body error: {err}"),
            )
                .into_response();
        }
    };

    let mut last_err = String::new();
    for base in candidates {
        let target_url = format!("{base}{path_and_query}");
        debug!(%method, %target_url, "proxying OpenAI request to Skulk peer");
        let mut req_builder = client.http.request(method.clone(), &target_url);
        for (name, value) in &headers {
            let n = name.as_str();
            if n.eq_ignore_ascii_case("host")
                || n.eq_ignore_ascii_case("content-length")
                || n.eq_ignore_ascii_case("connection")
            {
                continue;
            }
            req_builder = req_builder.header(name, value);
        }
        if !body_bytes.is_empty() {
            req_builder = req_builder.body(body_bytes.clone());
        }

        match req_builder.send().await {
            Ok(upstream) => {
                let status = upstream.status();
                let mut resp_headers = HeaderMap::new();
                for (name, value) in upstream.headers() {
                    let n = name.as_str();
                    if n.eq_ignore_ascii_case("transfer-encoding")
                        || n.eq_ignore_ascii_case("connection")
                    {
                        continue;
                    }
                    resp_headers.insert(name.clone(), value.clone());
                }
                // Stream upstream body directly so SSE `stream: true` responses flush token-by-token.
                let stream = upstream
                    .bytes_stream()
                    .map_err(std::io::Error::other);
                let body = Body::from_stream(stream);
                let mut builder = Response::builder().status(status);
                if let Some(hdrs) = builder.headers_mut() {
                    *hdrs = resp_headers;
                }
                return builder
                    .body(body)
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
            Err(err) => {
                last_err = format!("upstream {target_url} failed: {err}");
            }
        }
    }

    (StatusCode::BAD_GATEWAY, last_err).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::{get, post};
    use serde_json::json;

    #[tokio::test]
    async fn loopback_openai_proxy_forwards_models_and_streaming_chat() {
        // Fake Skulk API server on ephemeral loopback port.
        let fake_api = Router::new()
            .route(
                "/v1/models",
                get(|| async { axum::Json(json!({"data": [{"id": "qwen-test"}]})) }),
            )
            .route(
                "/v1/chat/completions",
                post(|| async {
                    let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n";
                    (
                        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                        sse,
                    )
                }),
            );
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let _ = axum::serve(upstream_listener, fake_api).await;
        });

        let client = InferenceClient::new(
            Arc::new(move || vec![format!("http://{upstream_addr}")]),
            Vec::new(),
        );
        let models = client.list_models().await.unwrap();
        assert_eq!(models["data"][0]["id"], "qwen-test");

        let proxy = LocalOpenAiProxy::start(client, 0).await.unwrap();
        let http = reqwest::Client::new();
        let resp = http
            .post(format!("{}/chat/completions", proxy.base_url()))
            .json(&json!({"model": "qwen-test", "stream": true, "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let text = resp.text().await.unwrap();
        assert!(text.contains("\"content\":\"hi\""));
        assert!(text.contains("[DONE]"));

        proxy.shutdown();
        upstream_task.abort();
    }
}
