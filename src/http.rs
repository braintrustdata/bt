//! Shared Braintrust API access and transport configuration.
use crate::auth::LoginContext;
use anyhow::{Context, Result};
pub use braintrust_sdk_rust::api::backend::btql::{BtqlOptions, Pagination};
pub use braintrust_sdk_rust::api::backend::{
    BtqlResponse, OperationOptions, ResponseParseError, RetryReason,
};
use reqwest::{Client, ClientBuilder, Response, Url};
use serde::{de::DeserializeOwned, Serialize};
use std::ffi::OsStr;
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
pub struct ApiClient(braintrust_sdk_rust::api::backend::BackendClient, String);
impl std::ops::Deref for ApiClient {
    type Target = braintrust_sdk_rust::api::backend::BackendClient;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl ApiClient {
    pub fn new(ctx: &LoginContext) -> Result<Self> {
        Ok(Self(
            braintrust_sdk_rust::api::backend::BackendClient::new(
                &ctx.api_url,
                &ctx.app_url,
                &ctx.api_key,
                &ctx.org_id,
                &ctx.org_name,
                BT_USER_AGENT,
            )?,
            ctx.app_url.clone(),
        ))
    }
    pub fn with_options(&self, options: OperationOptions) -> Self {
        Self(self.0.with_options(options), self.1.clone())
    }
    pub fn app_url(&self) -> &str {
        &self.1
    }

    /// Shared transport for Braintrust routes outside the SDK's generated API.
    pub(crate) fn routes(&self, custom_ca_pem: Option<&OsStr>) -> Result<ApiRoutes> {
        let mut builder = configured_http_builder(
            Client::builder()
                .connect_timeout(DEFAULT_HTTP_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none()),
        );
        if let Some(pem) = custom_ca_pem {
            let pem = pem
                .to_str()
                .context("BRAINTRUST_CUSTOM_CA_BUNDLE must contain valid UTF-8 PEM data")?;
            let roots = reqwest::Certificate::from_pem_bundle(pem.as_bytes())
                .context("invalid BRAINTRUST_CUSTOM_CA_BUNDLE")?;
            anyhow::ensure!(
                !roots.is_empty(),
                "BRAINTRUST_CUSTOM_CA_BUNDLE contains no PEM certificates"
            );
            for root in roots {
                builder = builder.add_root_certificate(root);
            }
        }
        Ok(ApiRoutes {
            http: builder
                .build()
                .context("build Braintrust route transport")?,
            token: self.api_key().into(),
            timeout: DEFAULT_HTTP_TIMEOUT,
        })
    }
}

#[derive(Clone)]
pub(crate) struct ApiRoutes {
    http: Client,
    token: String,
    timeout: Duration,
}

impl ApiRoutes {
    pub(crate) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub(crate) async fn get<T: DeserializeOwned>(&self, url: Url) -> Result<T> {
        self.json(self.http.get(url).bearer_auth(&self.token)).await
    }

    pub(crate) async fn get_public<T: DeserializeOwned>(&self, url: &str) -> Result<T> {
        self.json(self.http.get(url)).await
    }

    pub(crate) async fn post<T: DeserializeOwned>(
        &self,
        url: Url,
        body: &impl Serialize,
    ) -> Result<T> {
        self.json(self.http.post(url).bearer_auth(&self.token).json(body))
            .await
    }

    /// Upload to a signed object URL using only the headers in the upload slot.
    pub(crate) async fn put_signed(
        &self,
        url: Url,
        headers: &std::collections::HashMap<String, String>,
        bytes: Vec<u8>,
    ) -> Result<()> {
        let is_azure = url
            .host_str()
            .is_some_and(|host| host.ends_with(".blob.core.windows.net"));
        let mut request = self.http.put(url);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if is_azure {
            request = request.header("x-ms-blob-type", "BlockBlob");
        }
        request
            .timeout(self.timeout)
            .body(bytes)
            .send()
            .await
            .and_then(Response::error_for_status)
            .map_err(reqwest::Error::without_url)
            .context("upload signed attachment")?;
        Ok(())
    }

    pub(crate) async fn post_no_content(&self, url: Url, body: &impl Serialize) -> Result<()> {
        Self::checked(
            self.http
                .post(url)
                .bearer_auth(&self.token)
                .json(body)
                .timeout(self.timeout)
                .send()
                .await?,
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn event_stream(&self, url: Url) -> Result<Response> {
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.token)
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .header(reqwest::header::ACCEPT_ENCODING, "identity")
            .send()
            .await?;
        Self::checked(response).await
    }

    async fn json<T: DeserializeOwned>(&self, request: reqwest::RequestBuilder) -> Result<T> {
        Self::checked(request.timeout(self.timeout).send().await?)
            .await?
            .json()
            .await
            .context("decode Braintrust API response")
    }

    async fn checked(response: Response) -> Result<Response> {
        let status = response.status();
        if !status.is_success() {
            return Err(braintrust_sdk_rust::api::backend::HttpError::new(
                status,
                response.text().await?,
            )
            .into());
        }
        Ok(response)
    }
}

pub use braintrust_sdk_rust::api::backend::{
    api_error, build_api_client, put_signed_url, put_signed_url_with_headers,
};

#[cfg(test)]
pub use braintrust_sdk_rust::api::backend::HttpError;
