//! Conditional reads of a `Watermarked` response: its [`DataRevision`] is
//! its `ETag`.
//!
//! ```text
//! GET or POST <a Watermarked read> [If-None-Match: "<revision>"]
//!   ─▶ the QueryApi method                      permission and the read first, always
//!        ├─ Err(e) ─▶ e.status() with e's JSON, Cache-Control: no-store
//!        └─ Ok(watermarked) ─▶ RevisionTag::of(watermarked.revision())
//!              ├─ If-None-Match names its ETag ─▶ 304, no body
//!              └─ otherwise ─▶ 200, the JSON, ETag and Cache-Control below
//! ```
//!
//! A followed view re-reads every aggregate on each bucket boundary and on
//! each traffic notification, and most answers have not changed. The
//! revision is a digest of the response's content, so two responses share
//! an `ETag` exactly when their JSON bodies are equal: a client keeps the
//! body it holds on `304`. `Cache-Control: private, no-cache` lets a
//! browser or the UI server store the response but never reuse it without
//! asking, and the check runs after the method returns `Ok`, so a `304`
//! only ever answers a caller the read itself admits.
//!
//! Every other JSON response stays `no-store`.

use super::frame::if_none_match_names;
use crate::aggregates::watermark::DataRevision;

/// The `Cache-Control` of a `Watermarked` response.
pub const CACHE_CONTROL: &str = "private, no-cache";

/// The validator of one `Watermarked` response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevisionTag(DataRevision);

impl RevisionTag {
    pub fn of(revision: DataRevision) -> Self {
        Self(revision)
    }

    /// The `ETag` header: the revision in lower-case hex, quoted (strong).
    pub fn etag(&self) -> String {
        format!("\"{}\"", self.0.digest().to_hex())
    }

    /// Whether a request's `If-None-Match` names this response, so the
    /// answer is `304 Not Modified`.
    pub fn not_modified(&self, if_none_match: Option<&str>) -> bool {
        if_none_match_names(if_none_match, &self.etag())
    }
}
