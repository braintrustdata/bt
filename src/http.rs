//! API access and transport configuration for unrelated downloads.
use crate::auth::LoginContext;
use anyhow::{Context, Result};
pub use braintrust_sdk_rust::api::backend::btql::{BtqlOptions, Pagination};
pub use braintrust_sdk_rust::api::backend::{
    BtqlResponse, OperationOptions, ResponseParseError, RetryReason,
};
use reqwest::ClientBuilder;
use serde::{de::DeserializeOwned, Serialize};
use std::time::Duration;
pub const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
pub const BT_USER_AGENT: &str = concat!("bt-cli/", env!("CARGO_PKG_VERSION"));
pub fn build_http_client(timeout: std::time::Duration) -> Result<reqwest::Client> {
    build_http_client_from_builder(reqwest::Client::builder().timeout(timeout))
}

pub fn build_http_client_from_builder(builder: ClientBuilder) -> Result<reqwest::Client> {
    configured_http_builder(builder)
        .build()
        .context("failed to build HTTP client")
}

fn configured_http_builder(builder: ClientBuilder) -> ClientBuilder {
    // Prefer the platform/native root store so standard envs like SSL_CERT_FILE
    // are honored consistently across the CLI.
    let roots = rustls_native_certs::load_native_certs()
        .certs
        .into_iter()
        .filter_map(|cert| reqwest::Certificate::from_der(cert.as_ref()).ok());
    builder.user_agent(BT_USER_AGENT).tls_certs_only(roots)
}

#[derive(Clone)]
pub struct ApiClient(braintrust_sdk_rust::api::backend::BackendClient);
impl std::ops::Deref for ApiClient {
    type Target = braintrust_sdk_rust::api::backend::BackendClient;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl ApiClient {
    pub fn new(ctx: &LoginContext) -> Result<Self> {
        Ok(Self(braintrust_sdk_rust::api::backend::BackendClient::new(
            &ctx.api_url,
            &ctx.app_url,
            &ctx.api_key,
            &ctx.org_id,
            &ctx.org_name,
            BT_USER_AGENT,
        )?))
    }
    pub fn with_options(&self, options: OperationOptions) -> Self {
        Self(self.0.with_options(options))
    }

    /// Post JSON to a backend endpoint that needs a request shape the SDK does not expose.
    pub async fn post<T: DeserializeOwned>(&self, path: &str, body: &impl Serialize) -> Result<T> {
        use braintrust_sdk_rust::api::{ApiError, Error};

        let http = build_http_client(DEFAULT_HTTP_TIMEOUT)?;
        let request = http
            .post(self.url(path))
            .bearer_auth(self.api_key())
            .json(body);
        let request = request.build().context("failed to build API request")?;
        let bytes = self
            .run(|| async {
                let request = request
                    .try_clone()
                    .expect("JSON request body can be cloned");
                let response = http.execute(request).await?;
                let status = response.status();
                if status.is_success() {
                    return Ok(response.bytes().await?);
                }
                let headers = response.headers().clone();
                let raw_body = response.bytes().await?.to_vec();
                Err(Error::<()>::Api(ApiError {
                    status: status.as_u16(),
                    headers,
                    body: String::from_utf8_lossy(&raw_body).into_owned(),
                    raw_body,
                    typed: None,
                    parse_error: None,
                }))
            })
            .await?;
        serde_json::from_slice(&bytes)
            .with_context(|| format!("failed to parse response from POST {path}"))
    }
}

pub use braintrust_sdk_rust::api::backend::{
    api_error, build_api_client, put_signed_url, put_signed_url_with_headers,
};

pub use braintrust_sdk_rust::api::backend::HttpError;
