use anyhow::{bail, Context, Result};
use futures_util::StreamExt;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::http::{ApiClient, ApiRoutes};

const AGENT_SLUG: &str = "loop-chat";
const THREAD_MODEL_EVENT: &str = "thread_model_config";
const THREAD_HARNESS_EVENT: &str = "agent_runtime.thread_harness";
const MAX_SSE_FRAME_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct Runtime {
    api: ApiRoutes,
    url: Url,
}

impl Runtime {
    pub(super) fn new(
        api: &ApiClient,
        routes: ApiRoutes,
        override_url: Option<&str>,
    ) -> Result<Self> {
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
        Ok(Self { api: routes, url })
    }

    pub(super) async fn agent(&self, project: Uuid) -> Result<Agent> {
        let mut url = self.endpoint(&["agent"])?;
        url.query_pairs_mut()
            .append_pair("project_id", &project.to_string())
            .append_pair("slug", AGENT_SLUG);
        let result: Agents = self
            .api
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
        self.api.get(url).await.context("list Loop threads")
    }

    pub(super) async fn create(
        &self,
        agent: &Agent,
        settings: Selection<'_>,
        name: Option<&str>,
    ) -> Result<Thread> {
        let url = self.endpoint(&["agent", &agent.id.to_string(), "thread"])?;
        let created: Created = self
            .api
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
        self.api.post(url, body).await.context("submit Loop turn")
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
        self.api.get(url).await.context("read Loop thread events")
    }

    pub(super) async fn thread_settings(&self, thread: &ThreadRef) -> Result<SavedThreadSettings> {
        let (model, harness) = tokio::join!(
            self.thread_config(thread, THREAD_MODEL_EVENT),
            self.thread_config(thread, THREAD_HARNESS_EVENT),
        );
        let model = model?
            .filter(|payload| payload["action"].as_str() == Some("set"))
            .map(|payload| SavedModelSettings {
                model: payload["model"].as_str().map(str::to_owned),
                endpoint_name: payload["endpoint_name"].as_str().map(str::to_owned),
            });
        let harness = harness?.and_then(|payload| payload["harness"].as_str().map(str::to_owned));
        Ok(SavedThreadSettings { model, harness })
    }

    async fn thread_config(&self, thread: &ThreadRef, event_type: &str) -> Result<Option<Value>> {
        let mut url = self.thread_endpoint(thread, &["event"])?;
        url.query_pairs_mut()
            .append_pair("direction", "desc")
            .append_pair("limit", "1")
            .append_pair("event_type", event_type);
        let page: EventPage = self
            .api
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

    pub(super) async fn save_thread_settings(
        &self,
        thread: &ThreadRef,
        selection: Selection<'_>,
    ) -> Result<()> {
        let url = self.thread_endpoint(thread, &["event"])?;
        let _: Value = self.api.post(url, &json!({"data": [
            {"type": "custom", "event_type": THREAD_HARNESS_EVENT,
                "payload": {"harness": selection.harness.unwrap_or("codex")}},
            {"type": "custom", "event_type": THREAD_MODEL_EVENT,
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
        let response = self.api.event_stream(url).await?;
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
        let mut parser = SseParser::default();
        while let Some(chunk) = stream.next().await {
            for byte in chunk? {
                let Some(frame) = parser.push(byte)? else {
                    continue;
                };
                match frame.name.as_str() {
                    "exo_event" => {
                        let event: Event =
                            serde_json::from_str(&frame.data).context("decode Loop watch event")?;
                        if event.turn_id.as_deref() == Some(turn_id)
                            && event.kind() != "lingua_stream_chunk"
                        {
                            return Ok(());
                        }
                    }
                    "error" => bail!("Loop event stream reported an error"),
                    _ => {}
                }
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
        self.api
            .post(url, approval)
            .await
            .context("submit Loop approval decision")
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
        "conversation_model_config" => THREAD_MODEL_EVENT,
        "agent_runtime.conversation_harness" => THREAD_HARNESS_EVENT,
        kind => kind,
    }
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

pub(super) struct SavedThreadSettings {
    pub model: Option<SavedModelSettings>,
    pub harness: Option<String>,
}

pub(super) struct SavedModelSettings {
    pub model: Option<String>,
    pub endpoint_name: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<&'a str>,
}

#[derive(Serialize)]
pub(super) struct UserMessage<'a> {
    pub role: &'static str,
    pub content: &'a super::attachments::Content,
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

#[derive(Default)]
struct SseParser {
    line: Vec<u8>,
    name: String,
    data: String,
    frame_bytes: usize,
    skip_lf: bool,
}

impl SseParser {
    fn push(&mut self, byte: u8) -> Result<Option<SseEvent>> {
        // A CR ends the line immediately. Swallow its optional LF even when
        // it arrives in a later network chunk.
        if std::mem::take(&mut self.skip_lf) && byte == b'\n' {
            return Ok(None);
        }
        self.frame_bytes += 1;
        if self.frame_bytes > MAX_SSE_FRAME_BYTES {
            bail!("Loop event exceeds the maximum frame size");
        }
        if !matches!(byte, b'\r' | b'\n') {
            self.line.push(byte);
            return Ok(None);
        }
        self.skip_lf = byte == b'\r';
        if self.line.is_empty() {
            self.frame_bytes = 0;
            let name = std::mem::take(&mut self.name);
            let mut data = std::mem::take(&mut self.data);
            return Ok(data.pop().map(|_| SseEvent { name, data }));
        }
        let line = std::str::from_utf8(&self.line).context("decode Loop SSE line")?;
        if !line.starts_with(':') {
            let (field, value) = line.split_once(':').unwrap_or((line, ""));
            let value = value.strip_prefix(' ').unwrap_or(value);
            match field {
                "event" => self.name = value.to_owned(),
                "data" => {
                    self.data.push_str(value);
                    self.data.push('\n');
                }
                _ => {}
            }
        }
        self.line.clear();
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_dispatches_mixed_line_endings_in_arrival_order() {
        let mut parser = SseParser::default();
        let chunks: &[&[u8]] = &[
            b"event: first\ndata: one\n\nevent: second\r",
            b"\ndata: two\r\n\r",
            b"\nevent: third\rdata: three\rdata: four\r\r",
        ];
        let events: Vec<_> = chunks
            .iter()
            .flat_map(|chunk| chunk.iter())
            .filter_map(|&byte| parser.push(byte).unwrap())
            .map(|event| (event.name, event.data))
            .collect();
        assert_eq!(
            events,
            [
                ("first".into(), "one".into()),
                ("second".into(), "two".into()),
                ("third".into(), "three\nfour".into())
            ]
        );
    }
}
