//! When an edge bucket is final.
//!
//! Buckets are keyed by `Confirmed::at`, the time the reader received the
//! content, not by when the gateway confirmed the transmission. A late
//! content match (a suspected transmission upgraded to confirmed) or a slow
//! consumer therefore adds to a bucket that has already closed. The
//! [`Watermark`] is the time before which that can no longer happen.
//!
//! **Definition.** L7 computes the watermark from a [`PipelineFrontier`]:
//!
//! ```text
//! settled = align_down( min( ticked_through − settle_after, oldest_pending ) )
//! ```
//!
//! - `settle_after` is `evidence_window + suspected_ttl`
//!   ([`CorrelationTiming::settle_after`]). After its tick at `τ` the
//!   correlator holds open no transmission whose time is before
//!   `τ − settle_after`, so any transmission it holds can still be
//!   confirmed only at or after that time.
//! - `oldest_pending` covers what the correlator and later stages have not
//!   processed yet: the earliest event time of an exchange still in flight
//!   at the proxy or of a delivery not yet acked on the way to the edge
//!   store (see `FrontierSource`).
//! - `align_down` rounds down to a bucket boundary, so a bucket is final
//!   exactly when its end is at or before the watermark
//!   ([`Watermark::finalizes`]).
//!
//! In a caught-up pipeline (nothing pending, every shard ticked through
//! now) the watermark is `now − settle_after`, rounded down to a bucket.
//! While a consumer lags or a delivery sits dead-lettered, the watermark
//! waits for it rather than declaring its buckets final.
//!
//! **Advancing.** L7 recomputes the watermark at least once per bucket width
//! and exposes `max(exposed, settled)`. The watermark *advances* when that
//! value strictly increases; each advance is published once as
//! `WatermarkAdvanced`. Values are bucket boundaries, so the watermark moves
//! in whole buckets: in steady state once per bucket width, and after a
//! stall in one jump.
//!
//! **What it promises.** Once a watermark `W` has been exposed, no bucket of
//! a topic-model version that has been activated whose window ends at or
//! before `W` changes again. Query results over such buckets can still
//! change through what is resolved at query time, which the response or the
//! feed reports separately: agent merges and unmerges, operator verdicts, and
//! the activation of another topic-model version.
//!
//! [`CorrelationTiming::settle_after`]: crate::derived::flow::timing::CorrelationTiming::settle_after

use serde::{Deserialize, Serialize};

use crate::aggregates::series::BucketWidth;
use crate::derived::flow::timing::{CorrelationTiming, sub};
use crate::support::{Blake3, TimeWindow, Timestamp};
use crate::wire::Rejected;

pub use crate::support::Watermark;

/// What L7 knows about the progress of everything upstream of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineFrontier {
    /// The earliest of the flow correlator shards' last processed ticks.
    pub ticked_through: Timestamp,
    /// The earliest event time of anything not yet processed on the way to
    /// the edge store; `None` when nothing is pending.
    pub oldest_pending: Option<Timestamp>,
}

impl Watermark {
    /// The watermark a frontier settles, by the definition in the module
    /// docs: always a boundary of `width`.
    pub fn settled(
        frontier: PipelineFrontier,
        timing: CorrelationTiming,
        width: BucketWidth,
    ) -> Self {
        let closed = sub(frontier.ticked_through, timing.settle_after());
        let earliest = frontier
            .oldest_pending
            .map_or(closed, |pending| pending.min(closed));
        Self::floor(earliest, width)
    }

    /// Whether every instant of `window` is before the watermark, so the
    /// buckets it covers are final.
    pub fn finalizes(self, window: TimeWindow) -> bool {
        window.end() <= self.at()
    }

    /// The exposed watermark after recomputing it as `settled`: `Some` with
    /// the new value when it advances, `None` when it does not. The exposed
    /// watermark never moves back.
    pub fn advance(self, settled: Watermark) -> Option<Watermark> {
        (settled > self).then_some(settled)
    }
}

/// An aggregate response, the watermark in effect when its read began,
/// and the response's revision. Every part of `value` before `watermark` is
/// final in the sense of the module docs.
///
/// Built only through [`Watermarked::new`], which computes the revision
/// from the watermark and the value ([`DataRevision::of`]), so a revision
/// always belongs to its value; decoding recomputes it and refuses a
/// mismatch. On the wire, `{"watermark": .., "revision": "<64 hex>",
/// "value": ..}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    rename_all = "snake_case",
    try_from = "RawWatermarked<T>",
    bound(
        serialize = "T: Serialize",
        deserialize = "T: Serialize + Deserialize<'de>"
    )
)]
pub struct Watermarked<T> {
    watermark: Watermark,
    revision: DataRevision,
    value: T,
}

/// [`Watermarked`]'s fields, decoded before the revision is checked.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct RawWatermarked<T> {
    watermark: Watermark,
    revision: DataRevision,
    value: T,
}

/// Why a decoded response is not a [`Watermarked`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidWatermarked {
    /// The revision is not the one its watermark and value give.
    RevisionMismatch {
        sent: DataRevision,
        computed: DataRevision,
    },
    Unrevisable(Unrevisable),
}

impl<T: Serialize> TryFrom<RawWatermarked<T>> for Watermarked<T> {
    type Error = Rejected<InvalidWatermarked>;

    fn try_from(raw: RawWatermarked<T>) -> Result<Self, Self::Error> {
        let reject = |error| Rejected::new("watermarked response", error);
        let checked = Self::new(raw.watermark, raw.value)
            .map_err(|error| reject(InvalidWatermarked::Unrevisable(error)))?;
        if checked.revision != raw.revision {
            return Err(reject(InvalidWatermarked::RevisionMismatch {
                sent: raw.revision,
                computed: checked.revision,
            }));
        }
        Ok(checked)
    }
}

impl<T: Serialize> Watermarked<T> {
    /// `value` read under `watermark`, with its revision. Fails only for a
    /// value with no JSON (a timestamp past year 9999), which no response
    /// can carry anyway.
    pub fn new(watermark: Watermark, value: T) -> Result<Self, Unrevisable> {
        let revision = DataRevision::of(watermark, &value)?;
        Ok(Self {
            watermark,
            revision,
            value,
        })
    }
}

impl<T> Watermarked<T> {
    /// The watermark read before the value.
    pub fn watermark(&self) -> Watermark {
        self.watermark
    }

    /// The response's revision ([`DataRevision`]).
    pub fn revision(&self) -> DataRevision {
        self.revision
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    pub fn into_value(self) -> T {
        self.value
    }

    /// The watermark and the value; the revision is derived from them.
    pub fn into_parts(self) -> (Watermark, T) {
        (self.watermark, self.value)
    }
}

/// A response's revision: the BLAKE3 of its watermark and value as the
/// compact JSON object `{"watermark": .., "value": ..}` (keys in that
/// order, `serde_json::to_vec`), the [`Watermarked`] encoding without the
/// revision. Equal exactly when the two responses' watermarks and values
/// are equal (BLAKE3 collisions aside), whichever request produced them,
/// so a client caches a response under it and an HTTP server answers a
/// conditional request (`If-None-Match`) with `304 Not Modified` when the
/// revision is the one the client holds. A client can recompute it from
/// the body it received.
///
/// A digest of the content, not a sequence: a server still computes the
/// response to compare revisions, and two reads equal in content have the
/// same revision even across restarts. A page's next cursor is part of its
/// value, so two pages whose cursors differ in text differ in revision.
///
/// On the wire, 64 lower-case hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DataRevision(Blake3);

/// A value with no JSON, so no revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unrevisable {
    pub reason: String,
}

impl DataRevision {
    /// The revision of `value` read under `watermark`.
    pub fn of<T: Serialize>(watermark: Watermark, value: &T) -> Result<Self, Unrevisable> {
        #[derive(Serialize)]
        struct Revised<'a, T> {
            watermark: Watermark,
            value: &'a T,
        }
        serde_json::to_vec(&Revised { watermark, value })
            .map(|bytes| Self(Blake3::of(&bytes)))
            .map_err(|error| Unrevisable {
                reason: error.to_string(),
            })
    }

    pub fn digest(self) -> Blake3 {
        self.0
    }
}
