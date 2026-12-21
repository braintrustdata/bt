use std::ops::Range;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use braintrust_sdk_rust::api::backend::extensions::{
    AttachmentRequest, AttachmentStatus, AttachmentStatusRequest, AttachmentUploadMetadata,
};
use serde::Serialize;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use crate::http::{ApiClient, ApiRoutes};

const MAX_FILES: usize = 8;
const MAX_FILE_BYTES: u64 = 20 * 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 40 * 1024 * 1024;

#[derive(Clone)]
pub(super) struct InlineFile {
    pub range: Range<usize>,
    pub path: PathBuf,
}

pub(super) struct Prompt {
    pub text: String,
    pub inline: Vec<InlineFile>,
    pub files: Vec<PathBuf>,
}

impl Prompt {
    pub(super) fn has_attachments(&self) -> bool {
        !self.inline.is_empty() || !self.files.is_empty()
    }

    pub(super) async fn prepare(self, client: &ApiClient, routes: &ApiRoutes) -> Result<Content> {
        if !self.has_attachments() {
            return Ok(Content::Text(self.text));
        }
        let paths = self.inline.iter().map(|file| &file.path).chain(&self.files);
        ensure!(
            paths.clone().count() <= MAX_FILES,
            "Loop accepts up to {MAX_FILES} attachments"
        );
        let mut uploads = Vec::new();
        let mut total = 0;
        for path in paths {
            let (reference, bytes) = read_file(path)
                .await
                .with_context(|| format!("read attachment {}", path.display()))?;
            total += bytes.len();
            ensure!(
                total <= MAX_TOTAL_BYTES,
                "Loop attachments exceed 40 MiB in total"
            );
            uploads.push((reference, bytes));
        }

        let mut parts = Vec::new();
        let mut offset = 0;
        let mut inline = self.inline.into_iter();
        for (reference, bytes) in uploads {
            if let Some(file) = inline.next() {
                push_text(&mut parts, &self.text[offset..file.range.start]);
                offset = file.range.end;
                parts.push(upload(client, routes, reference, bytes).await?);
            } else {
                push_text(&mut parts, &self.text[offset..]);
                offset = self.text.len();
                parts.push(upload(client, routes, reference, bytes).await?);
            }
        }
        push_text(&mut parts, &self.text[offset..]);
        Ok(Content::Parts(parts))
    }
}

fn push_text(parts: &mut Vec<Part>, text: &str) {
    if !text.is_empty() {
        parts.push(Part::Text {
            text: text.to_owned(),
        });
    }
}

async fn read_file(path: &Path) -> Result<(Reference, Vec<u8>)> {
    let filename = path
        .file_name()
        .and_then(|name| name.to_str())
        .context("invalid attachment filename")?;
    let metadata = tokio::fs::metadata(path).await?;
    ensure!(metadata.is_file(), "attachment must be a regular file");
    ensure!(
        metadata.len() <= MAX_FILE_BYTES,
        "attachment exceeds 20 MiB"
    );
    let content_type = mime_guess::from_path(path)
        .first_or_octet_stream()
        .to_string();
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(
        bytes.len() as u64 <= MAX_FILE_BYTES,
        "attachment exceeds 20 MiB"
    );
    Ok((
        Reference {
            kind: "braintrust_attachment",
            filename: filename.into(),
            content_type,
            key: Uuid::new_v4().to_string(),
        },
        bytes,
    ))
}

async fn upload(
    client: &ApiClient,
    routes: &ApiRoutes,
    reference: Reference,
    bytes: Vec<u8>,
) -> Result<Part> {
    let request = AttachmentRequest::new(
        reference.key.clone(),
        reference.filename.clone(),
        reference.content_type.clone(),
        client.org_id().to_owned(),
    );
    async {
        let slot: AttachmentUploadMetadata = routes
            .post(client.url("/attachment").parse()?, &request)
            .await?;
        routes
            .put_signed(
                slot.signed_url
                    .parse()
                    .context("invalid signed attachment URL")?,
                &slot.headers,
                bytes,
            )
            .await?;
        routes
            .post_no_content(
                client.url("/attachment/status").parse()?,
                &AttachmentStatusRequest::new(request.key, request.org_id, AttachmentStatus::Done),
            )
            .await
    }
    .await
    .with_context(|| format!("upload attachment {}", reference.filename))?;
    let media_type = reference.content_type.clone();
    Ok(if media_type.starts_with("image/") {
        Part::Image {
            image: reference,
            media_type,
        }
    } else {
        Part::File {
            filename: reference.filename.clone(),
            data: reference,
            media_type,
        }
    })
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Content {
    Text(String),
    Parts(Vec<Part>),
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Part {
    Text {
        text: String,
    },
    Image {
        image: Reference,
        media_type: String,
    },
    File {
        data: Reference,
        filename: String,
        media_type: String,
    },
}

#[derive(Serialize)]
pub(super) struct Reference {
    #[serde(rename = "type")]
    kind: &'static str,
    filename: String,
    content_type: String,
    key: String,
}
