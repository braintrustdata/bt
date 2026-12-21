use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::runtime::Event;

pub(super) enum ApprovalEvent<'a> {
    Requested(Option<&'a str>),
    Responded(Option<&'a str>),
}

pub(super) fn approval_event(event: &Event) -> Option<ApprovalEvent<'_>> {
    let kind = event.custom_kind()?;
    let id = event
        .data
        .pointer("/payload/approval_id")
        .and_then(Value::as_str);
    match kind {
        "agent_runtime.approval_requested" => Some(ApprovalEvent::Requested(id)),
        "agent_runtime.approval_response" => Some(ApprovalEvent::Responded(id)),
        _ => None,
    }
}

#[derive(Debug)]
pub(super) struct Approval {
    pub session_id: String,
    pub approval_id: String,
    pub tool_name: Option<String>,
    pub message: Option<String>,
    pub justification: Option<String>,
    pub request: Value,
}

#[derive(Deserialize)]
struct ApprovalPayload {
    approval_id: String,
    tool_name: Option<String>,
    message: Option<String>,
    justification: Option<String>,
    #[serde(default)]
    request: Value,
}

impl Approval {
    pub(super) fn from_event(event: &Event) -> Result<Self> {
        let payload: ApprovalPayload = serde_json::from_value(event.data["payload"].clone())
            .context("invalid Loop approval request")?;
        Ok(Self {
            session_id: event
                .session_id
                .clone()
                .context("Loop approval is missing its session ID")?,
            approval_id: payload.approval_id,
            tool_name: payload.tool_name,
            message: payload.message,
            justification: payload.justification,
            request: payload.request,
        })
    }
}

#[derive(Serialize)]
pub(super) struct Message {
    pub role: String,
    pub text: String,
}

pub(super) fn messages(event: &Event) -> impl Iterator<Item = Message> + '_ {
    event
        .data
        .get("messages")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|message| {
            let role = message.get("role")?.as_str()?;
            if !matches!(role, "user" | "assistant") {
                return None;
            }
            let text = match message.get("content")? {
                Value::String(text) => text.clone(),
                Value::Array(parts) => parts
                    .iter()
                    .filter_map(|part| part.get("text").and_then(Value::as_str))
                    .collect::<String>(),
                _ => return None,
            };
            (!text.trim().is_empty()).then(|| Message {
                role: role.into(),
                text,
            })
        })
}
