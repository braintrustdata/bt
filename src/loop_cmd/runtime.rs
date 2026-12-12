use anyhow::{bail, Context, Result};
use braintrust_sdk_rust::api::backend::HttpError;
use futures_util::StreamExt;
use reqwest::{Client, Method, Response, Url};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::http::{build_http_client_from_builder, ApiClient, DEFAULT_HTTP_TIMEOUT};

const AGENT_SLUG: &str = "loop-chat";
const MAX_SSE_FRAME_BYTES: usize = 8 * 1024 * 1024;

// Loop is outside the pinned SDK's public API. Use bt's TLS configuration
// and the selected ApiClient's credential until the SDK exposes its transport.
pub(super) struct Runtime {
    http: Client,
    url: Url,
    token: String,
}

impl Runtime {
    pub(super) fn new(api: &ApiClient, override_url: Option<&str>) -> Result<Self> {
        let default_url = format!("{}/loop/runtime", api.base_url().trim_end_matches('/'));
        let mut url = Url::parse(override_url.unwrap_or(&default_url).trim())
            .context("invalid Loop runtime URL")?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            bail!("Loop runtime URL must be an HTTP(S) base URL without credentials, a query or a fragment");
        }
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("invalid Loop runtime base URL"))?
            .pop_if_empty();
        let http = build_http_client_from_builder(
            Client::builder()
                .connect_timeout(DEFAULT_HTTP_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none()),
        )?;
        Ok(Self {
            http,
            url,
            token: api.api_key().into(),
        })
    }

    pub(super) async fn agent(&self, project: Uuid) -> Result<Agent> {
        let mut url = self.endpoint(&["agent"])?;
        url.query_pairs_mut()
            .append_pair("project_id", &project.to_string())
            .append_pair("slug", AGENT_SLUG);
        let result: Agents = self
            .get(url)
            .await
            .context("resolve the project Loop agent")?;
        let mut agents = result.agents.into_iter();
        match (agents.next(), agents.next()) {
            (Some(agent), None) => Ok(agent),
            (None, _) => bail!("Loop agent not found for this project"),
            _ => bail!("multiple Loop agents matched this project"),
        }
    }

    pub(super) async fn list(
        &self,
        agent: &Agent,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<ThreadPage> {
        let mut url = self.endpoint(&["agent", &agent.id.to_string(), "thread"])?;
        url.query_pairs_mut()
            .append_pair("limit", &limit.to_string());
        if let Some(cursor) = cursor {
            url.query_pairs_mut().append_pair("cursor", cursor);
        }
        self.get(url).await.context("list Loop threads")
    }

    pub(super) async fn create(
        &self,
        agent: &Agent,
        settings: Selection<'_>,
        name: Option<&str>,
    ) -> Result<Thread> {
        let url = self.endpoint(&["agent", &agent.id.to_string(), "thread"])?;
        let created: Created = self
            .post(
                url,
                &CreateThread {
                    thread_name: name,
                    settings,
                    visibility: "owner",
                },
            )
            .await
            .context("create Loop thread")?;
        Ok(created.thread)
    }

    pub(super) async fn submit(
        &self,
        thread: &ThreadRef,
        body: &SubmitTurn<'_>,
    ) -> Result<Submission> {
        let url = self.thread_endpoint(thread, &["turn"])?;
        self.post(url, body).await.context("submit Loop turn")
    }

    pub(super) async fn events(
        &self,
        thread: &ThreadRef,
        query: EventQuery<'_>,
    ) -> Result<EventPage> {
        let mut url = self.thread_endpoint(thread, &["event"])?;
        let mut params = url.query_pairs_mut();
        params.append_pair("limit", &query.limit.to_string());
        params.append_pair("direction", if query.latest_first { "desc" } else { "asc" });
        if let Some(cursor) = query.cursor {
            params.append_pair("after", cursor);
        }
        if let Some(turn) = query.turn_id {
            params.append_pair("turn_id", turn);
        }
        drop(params);
        self.get(url).await.context("read Loop thread events")
    }

    pub(super) async fn thread_config(
        &self,
        thread: &ThreadRef,
        event_type: &str,
    ) -> Result<Option<Value>> {
        let mut url = self.thread_endpoint(thread, &["event"])?;
        url.query_pairs_mut()
            .append_pair("direction", "desc")
            .append_pair("limit", "1")
            .append_pair("event_type", event_type);
        let page: EventPage = self
            .get(url)
            .await
            .context("read saved Loop thread settings")?;
        Ok(page
            .events
            .into_iter()
            .find(|event| {
                event
                    .custom_kind()
                    .is_some_and(|kind| event_type_alias(kind) == event_type)
            })
            .and_then(|event| event.data.get("payload").cloned()))
    }

    pub(super) async fn save_thread_config(
        &self,
        thread: &ThreadRef,
        selection: Selection<'_>,
    ) -> Result<()> {
        let url = self.thread_endpoint(thread, &["event"])?;
        let _: Value = self.post(url, &json!({"data": [
            {"type": "custom", "event_type": "agent_runtime.thread_harness",
                "payload": {"harness": selection.harness.unwrap_or("codex")}},
            {"type": "custom", "event_type": "thread_model_config",
                "payload": {"action": "set", "model": selection.model, "endpoint_name": selection.endpoint_name}},
        ]})).await.context("save Loop thread settings")?;
        Ok(())
    }

    /// The stream wakes the waiter. Durable events determine the turn result.
    pub(super) async fn watch(
        &self,
        thread: &ThreadRef,
        turn_id: &str,
        after: Option<&str>,
    ) -> Result<()> {
        let mut url = self.thread_endpoint(thread, &["event", "watch"])?;
        if let Some(after) = after {
            url.query_pairs_mut().append_pair("after", after);
        }
        let response = self
            .request(Method::GET, url)
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .header(reqwest::header::ACCEPT_ENCODING, "identity")
            .send()
            .await?;
        let response = checked(response).await?;
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        if !content_type
            .split(';')
            .next()
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"))
        {
            bail!("Loop watch did not return an event stream");
        }
        let mut stream = response.bytes_stream();
        let mut buffer = Vec::new();
        while let Some(chunk) = stream.next().await {
            buffer.extend_from_slice(&chunk?);
            while let Some((boundary, separator)) = sse_event_boundary(&buffer) {
                if boundary > MAX_SSE_FRAME_BYTES {
                    bail!("Loop event exceeds the maximum frame size");
                }
                let frame = parse_sse_event(&buffer[..boundary])?;
                buffer.drain(..boundary + separator);
                if let Some(frame) = frame {
                    match frame.name.as_str() {
                        "exo_event" => {
                            let event: Event = serde_json::from_str(&frame.data)
                                .context("decode Loop watch event")?;
                            if event.turn_id.as_deref() == Some(turn_id)
                                && event.kind() != "lingua_stream_chunk"
                            {
                                return Ok(());
                            }
                        }
                        "error" => bail!("Loop event stream failed: {}", frame.data),
                        _ => {}
                    }
                }
            }
            if buffer.len() > MAX_SSE_FRAME_BYTES {
                bail!("Loop event exceeds the maximum frame size");
            }
        }
        Ok(())
    }

    pub(super) async fn approve(
        &self,
        thread: &ThreadRef,
        turn_id: &str,
        approval: &ApprovalResponse<'_>,
    ) -> Result<ApprovalAcknowledgment> {
        let url = self.thread_endpoint(thread, &["turn", turn_id, "approval-response"])?;
        self.post(url, approval)
            .await
            .context("submit Loop approval decision")
    }

    fn request(&self, method: Method, url: Url) -> reqwest::RequestBuilder {
        self.http.request(method, url).bearer_auth(&self.token)
    }

    async fn get<T: DeserializeOwned>(&self, url: Url) -> Result<T> {
        let response = self
            .request(Method::GET, url)
            .timeout(DEFAULT_HTTP_TIMEOUT)
            .send()
            .await?;
        checked(response)
            .await?
            .json()
            .await
            .context("decode Loop response")
    }

    async fn post<T: DeserializeOwned>(&self, url: Url, body: &impl Serialize) -> Result<T> {
        let response = self
            .request(Method::POST, url)
            .timeout(DEFAULT_HTTP_TIMEOUT)
            .json(body)
            .send()
            .await?;
        checked(response)
            .await?
            .json()
            .await
            .context("decode Loop response")
    }

    fn endpoint(&self, path: &[&str]) -> Result<Url> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("invalid Loop runtime base URL"))?
            .extend(path);
        Ok(url)
    }

    fn thread_endpoint(&self, thread: &ThreadRef, path: &[&str]) -> Result<Url> {
        let mut url = self.endpoint(&[
            "agent",
            &thread.agent.to_string(),
            "thread",
            &thread.id.to_string(),
        ])?;
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("invalid Loop runtime base URL"))?
            .extend(path);
        Ok(url)
    }
}

fn event_type_alias(kind: &str) -> &str {
    match kind {
        "conversation_model_config" => "thread_model_config",
        "agent_runtime.conversation_harness" => "agent_runtime.thread_harness",
        kind => kind,
    }
}

async fn checked(response: Response) -> Result<Response> {
    let status = response.status();
    if !status.is_success() {
        return Err(HttpError::new(status, response.text().await?).into());
    }
    Ok(response)
}

#[derive(Debug, Deserialize)]
pub(super) struct Agent {
    pub id: Uuid,
}

#[derive(Deserialize)]
struct Agents {
    agents: Vec<Agent>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Thread {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
}

#[derive(Clone, Copy)]
pub(super) struct ThreadRef {
    pub agent: Uuid,
    pub id: Uuid,
}

#[derive(Serialize, Deserialize)]
pub(super) struct ThreadPage {
    pub threads: Vec<Thread>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
pub(super) struct Selection<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub harness: Option<&'a str>,
    pub model: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint_name: Option<&'a str>,
}

#[derive(Serialize)]
struct CreateThread<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    thread_name: Option<&'a str>,
    #[serde(flatten)]
    settings: Selection<'a>,
    visibility: &'static str,
}

#[derive(Deserialize)]
struct Created {
    thread: Thread,
}

#[derive(Serialize)]
pub(super) struct SubmitTurn<'a> {
    pub input: [UserMessage<'a>; 1],
    #[serde(flatten)]
    pub settings: Selection<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<&'a str>,
    pub origin_channel: &'static str,
}

#[derive(Serialize)]
pub(super) struct UserMessage<'a> {
    pub role: &'static str,
    pub content: &'a str,
}

#[derive(Deserialize)]
pub(super) struct Submission {
    pub thread: Thread,
    pub turn: Turn,
}

#[derive(Deserialize)]
pub(super) struct Turn {
    pub id: String,
}

pub(super) struct EventQuery<'a> {
    pub turn_id: Option<&'a str>,
    pub cursor: Option<&'a str>,
    pub limit: u32,
    pub latest_first: bool,
}

#[derive(Deserialize)]
pub(super) struct EventPage {
    pub events: Vec<Event>,
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Event {
    pub id: String,
    pub turn_id: Option<String>,
    pub session_id: Option<String>,
    pub data: Value,
}

impl Event {
    pub(super) fn kind(&self) -> &str {
        self.data
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    pub(super) fn custom_kind(&self) -> Option<&str> {
        self.data.get("event_type").and_then(Value::as_str)
    }
}

#[derive(Serialize)]
pub(super) struct ApprovalResponse<'a> {
    pub session_id: &'a str,
    pub approval_id: &'a str,
    pub approved: bool,
}

#[derive(Serialize, Deserialize)]
pub(super) struct ApprovalAcknowledgment {
    event_id: String,
}

struct SseEvent {
    name: String,
    data: String,
}

fn sse_event_boundary(buffer: &[u8]) -> Option<(usize, usize)> {
    if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
        return Some((index, 4));
    }
    buffer
        .windows(2)
        .position(|window| window == b"\n\n")
        .map(|index| (index, 2))
}

fn parse_sse_event(raw_event: &[u8]) -> Result<Option<SseEvent>> {
    if raw_event.is_empty() {
        return Ok(None);
    }
    let text = std::str::from_utf8(raw_event).context("failed to parse Loop Runtime SSE frame")?;
    let mut name = "message".to_string();
    let mut data = Vec::new();
    for raw_line in text.lines() {
        let line = raw_line.trim_end_matches('\r');
        if let Some(value) = line.strip_prefix("event:") {
            name = value.trim().to_string();
        } else if let Some(value) = line.strip_prefix("data:") {
            data.push(value.trim_start().to_string());
        }
    }
    Ok(Some(SseEvent {
        name,
        data: data.join("\n"),
    }))
}
