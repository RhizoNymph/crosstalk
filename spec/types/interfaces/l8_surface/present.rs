//! Where the gateway is now and what it is configured with: the values a
//! client needs before it can build a valid request (`QueryApi::present`).
//!
//! Every field answers a question the other queries cannot:
//!
//! - **`now`.** A default view is "the last 24 hours", and a followed view
//!   ends at `now` rounded up to a bucket. The watermark trails the newest
//!   data by the settling delay, so it is not the present; the gateway's
//!   wall clock is: the injected `Clock` that stamps what it receives, read
//!   through a [`PresentClock`], so it never goes back within a gateway
//!   process and is never before the exposed watermark, even when the wall
//!   clock steps back.
//! - **`bucket_width`.** Graph, channel, agent and series queries refuse a
//!   window off bucket boundaries (`InvalidInput(UnalignedWindow)`) and a
//!   series grid built for another width (`InvalidInput(BucketWidthMismatch)`).
//!   A client snaps its windows and builds its `SeriesGrid` with this width,
//!   which is L7's (`EdgeStore::bucket_width`). It is fixed for the life of
//!   a gateway process (no config load changes it), so a client reads it
//!   once and caches it; a gateway restarted with another width refuses
//!   windows aligned to the old one as `UnalignedWindow`, and a client
//!   reads the present again.
//! - **`export_formats`.** The formats `export` writes, in the order a form
//!   offers them; any other is `InvalidInput(UnsupportedFormat)`.
//! - **`current_rule_version`.** The topic-model version a new or updated
//!   watched-topic rule must name (`AlertRuleStore::create`, `update`):
//!   the version the alerts consumer last made current on
//!   `TopicVersionReady`. It can be newer than the active version, which
//!   waits for L7's buckets, and it lags the catalog by the consumer's
//!   delay, so the topic history alone cannot give it. A rule naming
//!   another version is `Conflict(TopicVersionNotCurrent)`.
//! - **`default_remap_threshold`.** What a watched-topic rule created
//!   without a remap threshold takes (`AlertRuleConfig`), so a rule form and
//!   the topic lineage view can show it.
//! - **`frame_retention_micros`.** How long a ready projection's frame is
//!   kept after its fit ([`FrameRetention`]), so a client can say when a
//!   projection will expire (`FrameRetention::expires_at` of
//!   `Fitted::fitted_at`) instead of learning it from `ProjectionNotRetained`.
//!
//! Only `now` changes from one read to the next. `current_rule_version`
//! changes when the alerts consumer handles `TopicVersionReady` (the live
//! feed's `TopicVersionReady` is the client's cue to re-read),
//! `bucket_width` never changes while the gateway runs, and the rest change
//! only with a config load, each audited as a `ConfigChange` where it has
//! one.
//!
//! A response, never a request: the server stamps `now` from its clock and
//! the rest from its config.

use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::aggregates::projection::FrameRetention;
use crate::aggregates::series::BucketWidth;
use crate::aggregates::topic::TopicModelVersion;
use crate::aggregates::watermark::Watermark;
use crate::support::{Clock, Similarity, Timestamp};

use super::export::ExportFormats;

/// `QueryApi::present`'s answer. Every field's type holds its own rule
/// (formats non-empty and distinct, a non-zero bucket width and retention,
/// a threshold in `0..=1`), so no combination of fields is invalid.
///
/// On the wire:
///
/// ```json
/// {"now": "2026-10-04T12:58:30.000000Z", "bucket_width": 300000000,
///  "export_formats": ["jsonl"], "current_rule_version": 4,
///  "default_remap_threshold": 0.8, "frame_retention_micros": 15552000000000}
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct Present {
    /// The gateway's wall clock when it answered.
    pub now: Timestamp,
    /// L7's bucket width (`EdgeStore::bucket_width`): every window a view
    /// sends starts and ends on a multiple of it.
    pub bucket_width: BucketWidth,
    /// The formats `export` writes, in the order a form offers them.
    pub export_formats: ExportFormats,
    /// The topic-model version watched-topic rules are written against.
    pub current_rule_version: TopicModelVersion,
    /// The remap threshold of a watched-topic rule created without one.
    pub default_remap_threshold: Similarity,
    /// How long a ready projection's frame is kept after its fit.
    pub frame_retention_micros: FrameRetention,
}

/// The clock `Present::now` is read from: the injected [`Clock`] the
/// gateway stamps what it receives with, made non-decreasing and never
/// before the watermark. Wall time can step back (an NTP correction); a
/// client that saw `now` must never see an earlier one from the same
/// gateway, or a followed window would slide back and a pinned view could
/// end after the head. Each reading is the latest of the clock, every
/// earlier reading and the exposed watermark's time.
///
/// Shared by every request of one surface: the last reading is an atomic,
/// so concurrent reads agree on the order they were taken in.
#[derive(Debug)]
pub struct PresentClock<C> {
    clock: C,
    last: AtomicU64,
}

impl<C: Clock> PresentClock<C> {
    pub fn new(clock: C) -> Self {
        Self {
            clock,
            last: AtomicU64::new(0),
        }
    }

    /// `max(clock.now(), every earlier reading, watermark.at())`, recorded
    /// as the latest reading. `watermark` is the one the surface reads from
    /// L7 for the same answer.
    pub fn now(&self, watermark: Watermark) -> Timestamp {
        let reading = self.clock.now().as_micros().max(watermark.at().as_micros());
        let previous = self.last.fetch_max(reading, Ordering::AcqRel);
        Timestamp::from_micros(previous.max(reading))
    }
}
