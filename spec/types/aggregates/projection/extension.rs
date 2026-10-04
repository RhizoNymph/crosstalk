//! Projection extensions: settled transmissions placed onto a ready
//! projection's fit, so a followed projection grows without a re-fit and
//! without moving a fitted point.
//!
//! ```text
//! fit:          window [start ─────────────────────── end)     sampled at watermark W0
//!                                        W0 ─┐
//! extension 1:                               [W0 ────── W1)     settled under W1
//! extension 2:                                          [W1 ── W2)
//! ```
//!
//! **Which projections extend.** A ready projection whose window ends after
//! its fit's watermark: its fit read the provisional tail, as a followed
//! view's fit does. A fit of a window already settled when it was fitted
//! never extends, so a historic citation stays exactly what was fitted.
//!
//! **What an extension holds.** Extension `n` covers a time range: the
//! first starts at the fit's watermark (its transmissions confirmed late
//! into the fit's provisional tail are placed too) and each later one
//! where the previous one ended, so the ranges are adjacent and never
//! overlap. It holds the transmissions confirmed in its range that the
//! projection's pinned filter admits and that have an embedding from the
//! projection's model, leaving out every transmission the fit or an
//! earlier extension already placed. Its range ends at or before the
//! watermark it was read under, so an extension holds only settled
//! transmissions and a cited `(projection, extension)` pair is final.
//!
//! **Room.** A projection never holds more than its `ProjectionParams`
//! limit: an extension takes at most the room the fit and the earlier
//! extensions left (`capacity`), choosing by smallest sample key as the
//! fit does. When the room is used up the projection is full and stops
//! extending ([`NextExtension::after`] is `None`). An extension is stored
//! only when it places at least one point; a range with none is covered
//! by the next extension's.
//!
//! **Placement.** Points are placed onto the fit's layout by
//! `LayoutFitter::place`, a deterministic function of the fit's embeddings
//! and coordinates, its params and the new embeddings, which never moves a
//! fitted point. Extensions are immutable once stored, read back exactly,
//! and expire with the projection's frame.
//!
//! **On the wire.** [`ExtensionInfo`] is JSON (`projection_extensions`);
//! its points are a [`ProjectionFrame`] served as `application/octet-stream`
//! (`projection_extension`), and a client joins the two with
//! [`ProjectionExtension::new`], as it joins a projection's record and
//! frame. [`ExtensionSeq`] is a request (a path and query parameter).

use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

use super::frame::ProjectionFrame;
use super::{ProjectionInfo, ProjectionLimit, ProjectionStatus, ProjectionStatusKind};
use crate::aggregates::topic::TopicModelVersion;
use crate::aggregates::watermark::Watermark;
use crate::ids::ProjectionId;
use crate::support::{TimeWindow, Timestamp};
use crate::wire::{Rejected, WireRequest};

/// An extension's place in its projection's sequence: 1, 2, 3, … On the
/// wire, the number; `0` is a decode error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ExtensionSeq(NonZeroU32);

/// A client names the extensions it already holds (`after`) and one to
/// fetch.
impl WireRequest for ExtensionSeq {}

impl ExtensionSeq {
    pub const FIRST: Self = Self(NonZeroU32::MIN);

    pub const fn new(seq: NonZeroU32) -> Self {
        Self(seq)
    }

    pub fn get(self) -> NonZeroU32 {
        self.0
    }

    /// The next extension's number; `None` past `u32::MAX`.
    pub fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

/// One stored extension: which projection, where in its sequence, the range
/// it covers, the watermark it was read under, how many transmissions the
/// range admitted, the room it had and the points it placed.
///
/// Built only through [`ExtensionInfo::new`]: the range ends at or before
/// the watermark, the watermark is no later than the placement, and it
/// placed `min(matching, capacity)` points, at least one. A response, never
/// a request: the server stamps `placed_at` and the watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", try_from = "RawExtensionInfo")]
pub struct ExtensionInfo {
    projection: ProjectionId,
    seq: ExtensionSeq,
    topic_version: TopicModelVersion,
    covers: TimeWindow,
    watermark: Watermark,
    matching: u64,
    capacity: ProjectionLimit,
    points: u32,
    placed_at: Timestamp,
}

/// Why an [`ExtensionInfo`] cannot be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidExtension {
    /// The range ends after the watermark: it would hold unsettled
    /// transmissions.
    NotSettled {
        covers: TimeWindow,
        watermark: Watermark,
    },
    /// The watermark is later than the placement it dates.
    WatermarkAfterPlacement,
    /// `points` is not `min(matching, capacity)`.
    WrongCount { expected: u64, got: u32 },
    /// An extension with no point is not stored.
    Empty,
}

/// [`ExtensionInfo`]'s fields, decoded without the checks.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct RawExtensionInfo {
    projection: ProjectionId,
    seq: ExtensionSeq,
    topic_version: TopicModelVersion,
    covers: TimeWindow,
    watermark: Watermark,
    matching: u64,
    capacity: ProjectionLimit,
    points: u32,
    placed_at: Timestamp,
}

impl TryFrom<RawExtensionInfo> for ExtensionInfo {
    type Error = Rejected<InvalidExtension>;

    fn try_from(raw: RawExtensionInfo) -> Result<Self, Self::Error> {
        Self::new(ExtensionParts {
            projection: raw.projection,
            seq: raw.seq,
            topic_version: raw.topic_version,
            covers: raw.covers,
            watermark: raw.watermark,
            matching: raw.matching,
            capacity: raw.capacity,
            points: raw.points,
            placed_at: raw.placed_at,
        })
        .map_err(|error| Rejected::new("projection extension", error))
    }
}

/// The fields of an [`ExtensionInfo`], before its checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtensionParts {
    pub projection: ProjectionId,
    pub seq: ExtensionSeq,
    pub topic_version: TopicModelVersion,
    pub covers: TimeWindow,
    pub watermark: Watermark,
    pub matching: u64,
    pub capacity: ProjectionLimit,
    pub points: u32,
    pub placed_at: Timestamp,
}

impl ExtensionInfo {
    pub fn new(parts: ExtensionParts) -> Result<Self, InvalidExtension> {
        if !parts.watermark.finalizes(parts.covers) {
            return Err(InvalidExtension::NotSettled {
                covers: parts.covers,
                watermark: parts.watermark,
            });
        }
        if parts.watermark.at() > parts.placed_at {
            return Err(InvalidExtension::WatermarkAfterPlacement);
        }
        let expected = parts.matching.min(u64::from(parts.capacity.get().get()));
        if u64::from(parts.points) != expected {
            return Err(InvalidExtension::WrongCount {
                expected,
                got: parts.points,
            });
        }
        if parts.points == 0 {
            return Err(InvalidExtension::Empty);
        }
        Ok(Self {
            projection: parts.projection,
            seq: parts.seq,
            topic_version: parts.topic_version,
            covers: parts.covers,
            watermark: parts.watermark,
            matching: parts.matching,
            capacity: parts.capacity,
            points: parts.points,
            placed_at: parts.placed_at,
        })
    }

    pub fn projection(&self) -> ProjectionId {
        self.projection
    }

    pub fn seq(&self) -> ExtensionSeq {
        self.seq
    }

    /// The projection's pinned topic version, which the points' topics are
    /// under.
    pub fn topic_version(&self) -> TopicModelVersion {
        self.topic_version
    }

    /// The confirmation times this extension's transmissions fall in.
    pub fn covers(&self) -> TimeWindow {
        self.covers
    }

    /// The watermark the range was read under; `covers` ends at or before
    /// it.
    pub fn watermark(&self) -> Watermark {
        self.watermark
    }

    /// Transmissions the range admitted that nothing had placed yet.
    pub fn matching(&self) -> u64 {
        self.matching
    }

    /// The room the projection had before this extension.
    pub fn capacity(&self) -> ProjectionLimit {
        self.capacity
    }

    /// Points placed: `min(matching, capacity)`, at least one.
    pub fn points(&self) -> u32 {
        self.points
    }

    pub fn placed_at(&self) -> Timestamp {
        self.placed_at
    }
}

/// What the next extension of a projection must be: its number, where its
/// range starts, the room it has and the projection's topic version. Built
/// from the ready job ([`NextExtension::after_fit`]) and then from each
/// stored extension in turn ([`NextExtension::after`]), so a store and an
/// extender agree on the chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextExtension {
    pub projection: ProjectionId,
    pub seq: ExtensionSeq,
    pub topic_version: TopicModelVersion,
    pub starts_at: Timestamp,
    /// Points the projection can still take, at least one.
    pub room: ProjectionLimit,
}

/// Why a projection takes no extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotExtendable {
    /// Queued, fitting, failed or expired.
    NotReady(ProjectionStatusKind),
    /// Its window ended at or before its fit's watermark: the fit read only
    /// settled transmissions, and a historic projection stays as fitted.
    Settled,
}

/// An extension that does not continue its projection's chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtensionChainError {
    Projection,
    TopicVersion,
    /// Not the next number in the sequence.
    Seq {
        expected: ExtensionSeq,
        got: ExtensionSeq,
    },
    /// The range does not start where the previous one ended.
    Start {
        expected: Timestamp,
        got: Timestamp,
    },
    /// The capacity is not the room left.
    Capacity {
        expected: ProjectionLimit,
        got: ProjectionLimit,
    },
}

impl NextExtension {
    /// The first extension of `info`'s projection: number 1, starting at the
    /// fit's watermark, with the room the fit left. `Ok(None)` when the fit
    /// filled the projection.
    pub fn after_fit(info: &ProjectionInfo) -> Result<Option<Self>, NotExtendable> {
        let ProjectionStatus::Ready(fitted) = info.status() else {
            return Err(NotExtendable::NotReady(info.status().kind()));
        };
        if info.spec().window().end() <= fitted.watermark.at() {
            return Err(NotExtendable::Settled);
        }
        let limit = info.spec().params().limit().get().get();
        Ok(room(limit.saturating_sub(fitted.points)).map(|room| Self {
            projection: info.id(),
            seq: ExtensionSeq::FIRST,
            topic_version: info.spec().topic_version(),
            starts_at: fitted.watermark.at(),
            room,
        }))
    }

    /// The extension after `stored`, which continues this one: `None` when
    /// `stored` used up the room (or the sequence ran out).
    pub fn after(self, stored: &ExtensionInfo) -> Option<Self> {
        Some(Self {
            seq: stored.seq.next()?,
            starts_at: stored.covers.end(),
            room: room(self.room.get().get().saturating_sub(stored.points))?,
            ..self
        })
    }

    /// Whether `extension` is this one: the same projection and version,
    /// the expected number, a range starting here and this room.
    pub fn check(&self, extension: &ExtensionInfo) -> Result<(), ExtensionChainError> {
        if extension.projection != self.projection {
            return Err(ExtensionChainError::Projection);
        }
        if extension.topic_version != self.topic_version {
            return Err(ExtensionChainError::TopicVersion);
        }
        if extension.seq != self.seq {
            return Err(ExtensionChainError::Seq {
                expected: self.seq,
                got: extension.seq,
            });
        }
        if extension.covers.start() != self.starts_at {
            return Err(ExtensionChainError::Start {
                expected: self.starts_at,
                got: extension.covers.start(),
            });
        }
        if extension.capacity != self.room {
            return Err(ExtensionChainError::Capacity {
                expected: self.room,
                got: extension.capacity,
            });
        }
        Ok(())
    }
}

/// `left` points of room, `None` for none.
fn room(left: u32) -> Option<ProjectionLimit> {
    ProjectionLimit::new(left).ok()
}

/// A stored extension as `QueryApi::projection_extension` returns it: its
/// record and its points.
///
/// Not serialized: on the wire the record is the JSON [`ExtensionInfo`] and
/// the points the frame's binary encoding, and a client rebuilds the pair
/// with [`ProjectionExtension::new`].
///
/// Built only through [`ProjectionExtension::new`]: the frame's header
/// agrees with the record (projection, topic version, watermark, capacity
/// as its sample size, matching and point counts) and every point was
/// confirmed in the range the record covers.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionExtension {
    info: ExtensionInfo,
    frame: ProjectionFrame,
}

/// How an extension's frame disagrees with its record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtensionMismatch {
    Projection,
    TopicVersion,
    Watermark,
    Capacity,
    Counts,
    /// A point confirmed outside the range the extension covers.
    OutsideRange {
        row: usize,
    },
}

impl ProjectionExtension {
    pub fn new(info: ExtensionInfo, frame: ProjectionFrame) -> Result<Self, ExtensionMismatch> {
        let header = frame.header();
        if header.projection != info.projection {
            return Err(ExtensionMismatch::Projection);
        }
        if header.topic_version != info.topic_version {
            return Err(ExtensionMismatch::TopicVersion);
        }
        if header.watermark != info.watermark {
            return Err(ExtensionMismatch::Watermark);
        }
        if header.limit != info.capacity {
            return Err(ExtensionMismatch::Capacity);
        }
        if header.matching != info.matching || frame.count() != info.points {
            return Err(ExtensionMismatch::Counts);
        }
        if let Some(row) = frame
            .columns()
            .confirmed_at
            .iter()
            .position(|at| !info.covers.contains(*at))
        {
            return Err(ExtensionMismatch::OutsideRange { row });
        }
        Ok(Self { info, frame })
    }

    pub fn info(&self) -> &ExtensionInfo {
        &self.info
    }

    pub fn frame(&self) -> &ProjectionFrame {
        &self.frame
    }
}
