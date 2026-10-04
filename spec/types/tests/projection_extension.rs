//! Projection extensions: the record's checks, the chain from the fit, and
//! the join of a record with its frame.

use std::num::NonZeroU16;

use crate::aggregates::edge::TopologyFilter;
use crate::aggregates::projection::extension::{
    ExtensionChainError, ExtensionInfo, ExtensionMismatch, ExtensionParts, ExtensionSeq,
    InvalidExtension, NextExtension, NotExtendable, ProjectionExtension,
};
use crate::aggregates::projection::frame::{FrameHeader, ProjectionFrame};
use crate::aggregates::projection::{
    Fitted, PointRoute, ProjectedPoint, ProjectionInfo, ProjectionLimit, ProjectionParams,
    ProjectionSpec, ProjectionStatus, ProjectionStatusKind,
};
use crate::aggregates::topic::{EmbeddingModel, TopicModelVersion};
use crate::ids::{OperatorId, ProjectionId};
use crate::support::{Finite, TimeWindow};
use crate::tests::fixtures::{agent, at, transmission, watermark};

const VERSION: TopicModelVersion = TopicModelVersion(3);

fn limit(n: u32) -> ProjectionLimit {
    ProjectionLimit::new(n).expect("fixture limits are in range")
}

fn id() -> ProjectionId {
    ProjectionId::from_ulid(77)
}

fn window(start: u64, end: u64) -> TimeWindow {
    TimeWindow::new(at(start), at(end)).expect("non-empty")
}

/// A projection of `[0, window_end)` sampling up to `sample` points.
fn spec(sample: u32, window_end: u64) -> ProjectionSpec {
    let params = ProjectionParams::new(
        limit(sample),
        ProjectionParams::DEFAULT_NEIGHBORS,
        ProjectionParams::DEFAULT_MIN_DIST_MILLI,
        42,
    )
    .expect("default params are valid");
    let model = EmbeddingModel {
        name: "test".into(),
        dimension: NonZeroU16::new(4).expect("non-zero"),
    };
    ProjectionSpec::new(
        window(0, window_end),
        TopologyFilter::default(),
        VERSION,
        params,
        model,
    )
}

/// Ready: fitted at 30 under the watermark at 15, `points` of `matching`.
fn ready(sample: u32, window_end: u64, matching: u64, points: u32) -> ProjectionInfo {
    let fitted = Fitted {
        started_at: at(20),
        fitted_at: at(30),
        watermark: watermark(at(15)),
        matching,
        points,
    };
    ProjectionInfo::new(
        id(),
        spec(sample, window_end),
        OperatorId::from_ulid(5),
        at(10),
        ProjectionStatus::Ready(fitted),
    )
    .expect("a valid ready job")
}

fn parts(
    seq: u32,
    covers: TimeWindow,
    capacity: u32,
    matching: u64,
    points: u32,
) -> ExtensionParts {
    ExtensionParts {
        projection: id(),
        seq: ExtensionSeq::new(std::num::NonZeroU32::new(seq).expect("non-zero")),
        topic_version: VERSION,
        covers,
        watermark: watermark(covers.end()),
        matching,
        capacity: limit(capacity),
        points,
        placed_at: covers.end(),
    }
}

fn extension(seq: u32, covers: TimeWindow, capacity: u32, matching: u64) -> ExtensionInfo {
    let points = u32::try_from(matching.min(u64::from(capacity))).expect("small");
    ExtensionInfo::new(parts(seq, covers, capacity, matching, points)).expect("a valid extension")
}

fn point(n: u128, confirmed_at: u64) -> ProjectedPoint {
    ProjectedPoint {
        transmission: transmission(n),
        from: agent(1),
        to: agent(2),
        route: PointRoute::Unobserved,
        topic: None,
        confirmed_at: at(confirmed_at),
        x: Finite::new(0.5).expect("finite"),
        y: Finite::new(-1.5).expect("finite"),
    }
}

fn frame_for(info: &ExtensionInfo, points: &[ProjectedPoint]) -> ProjectionFrame {
    let header = FrameHeader {
        projection: info.projection(),
        topic_version: info.topic_version(),
        watermark: info.watermark(),
        limit: info.capacity(),
        matching: info.matching(),
    };
    ProjectionFrame::from_points(header, points).expect("a valid frame")
}

/// `analysis.projection.extension-settled-and-counted`: an extension's
/// range ends at or before its watermark, the watermark is no later than
/// the placement, and it places `min(matching, capacity)` points, at least
/// one.
#[test]
fn an_extension_record_holds_only_settled_points_within_its_room() {
    let covers = window(15, 40);
    assert!(ExtensionInfo::new(parts(1, covers, 5, 3, 3)).is_ok());
    assert!(ExtensionInfo::new(parts(1, covers, 2, 3, 2)).is_ok());
    let unsettled = ExtensionParts {
        watermark: watermark(at(30)),
        ..parts(1, covers, 5, 3, 3)
    };
    assert_eq!(
        ExtensionInfo::new(unsettled),
        Err(InvalidExtension::NotSettled {
            covers,
            watermark: watermark(at(30))
        })
    );
    let early = ExtensionParts {
        placed_at: at(39),
        ..parts(1, covers, 5, 3, 3)
    };
    assert_eq!(
        ExtensionInfo::new(early),
        Err(InvalidExtension::WatermarkAfterPlacement)
    );
    assert_eq!(
        ExtensionInfo::new(parts(1, covers, 2, 3, 3)),
        Err(InvalidExtension::WrongCount {
            expected: 2,
            got: 3
        })
    );
    assert_eq!(
        ExtensionInfo::new(parts(1, covers, 5, 0, 0)),
        Err(InvalidExtension::Empty)
    );
}

/// `analysis.projection.extension-chain`: the first extension starts at
/// the fit's watermark with the room the fit left; each next one starts
/// where the previous ended, numbered one more, with the room left; the
/// chain ends when the room is used up.
#[test]
fn the_chain_starts_at_the_fits_watermark_and_stays_adjacent() {
    let info = ready(10, 1_000, 6, 6);
    let first = NextExtension::after_fit(&info)
        .expect("extendable")
        .expect("room left");
    assert_eq!(first.seq, ExtensionSeq::FIRST);
    assert_eq!(first.starts_at, at(15));
    assert_eq!(first.room, limit(4));
    assert_eq!(first.topic_version, VERSION);
    let one = extension(1, window(15, 40), 4, 3);
    assert_eq!(first.check(&one), Ok(()));
    let second = first.after(&one).expect("room left");
    assert_eq!(second.seq.get().get(), 2);
    assert_eq!(second.starts_at, at(40));
    assert_eq!(second.room, limit(1));
    // Out of order, a gap, an overlap and the wrong room are refused.
    assert_eq!(
        second.check(&extension(3, window(40, 60), 1, 1)),
        Err(ExtensionChainError::Seq {
            expected: second.seq,
            got: ExtensionSeq::new(std::num::NonZeroU32::new(3).expect("non-zero")),
        })
    );
    assert_eq!(
        second.check(&extension(2, window(45, 60), 1, 1)),
        Err(ExtensionChainError::Start {
            expected: at(40),
            got: at(45)
        })
    );
    assert_eq!(
        second.check(&extension(2, window(30, 60), 1, 1)),
        Err(ExtensionChainError::Start {
            expected: at(40),
            got: at(30)
        })
    );
    assert_eq!(
        second.check(&extension(2, window(40, 60), 4, 1)),
        Err(ExtensionChainError::Capacity {
            expected: limit(1),
            got: limit(4)
        })
    );
    // Its last point fills the projection.
    let two = extension(2, window(40, 60), 1, 5);
    assert_eq!(second.check(&two), Ok(()));
    assert_eq!(second.after(&two), None);
}

#[test]
fn only_a_ready_fit_of_the_provisional_tail_with_room_extends() {
    // Window [0, 1000) fitted under the watermark at 15: extendable.
    assert!(NextExtension::after_fit(&ready(10, 1_000, 6, 6)).is_ok());
    // A window that ended before the watermark was fitted settled.
    assert_eq!(
        NextExtension::after_fit(&ready(10, 15, 6, 6)),
        Err(NotExtendable::Settled)
    );
    // A fit that filled the projection has no room.
    assert_eq!(NextExtension::after_fit(&ready(6, 1_000, 9, 6)), Ok(None));
    let queued = ProjectionInfo::queued(id(), spec(10, 1_000), OperatorId::from_ulid(5), at(10));
    assert_eq!(
        NextExtension::after_fit(&queued),
        Err(NotExtendable::NotReady(ProjectionStatusKind::Queued))
    );
}

/// `analysis.projection.extension-frame-matches`: a record joins only the
/// frame that belongs to it, whose points were all confirmed in its range.
#[test]
fn an_extension_joins_only_its_own_frame() {
    let info = extension(1, window(15, 40), 4, 2);
    let points = [point(1, 20), point(2, 39)];
    let joined = ProjectionExtension::new(info, frame_for(&info, &points)).expect("they agree");
    assert_eq!(joined.info(), &info);
    assert_eq!(joined.frame().count(), 2);
    let outside = [point(1, 20), point(2, 40)];
    assert_eq!(
        ProjectionExtension::new(info, frame_for(&info, &outside)),
        Err(ExtensionMismatch::OutsideRange { row: 1 })
    );
    let other = extension(1, window(15, 40), 4, 3);
    assert_eq!(
        ProjectionExtension::new(other, frame_for(&info, &points)),
        Err(ExtensionMismatch::Counts)
    );
    let roomier = extension(1, window(15, 40), 5, 2);
    assert_eq!(
        ProjectionExtension::new(roomier, frame_for(&info, &points)),
        Err(ExtensionMismatch::Capacity)
    );
    let later = ExtensionInfo::new(ExtensionParts {
        watermark: watermark(at(50)),
        placed_at: at(50),
        ..parts(1, window(15, 40), 4, 2, 2)
    })
    .expect("valid");
    assert_eq!(
        ProjectionExtension::new(later, frame_for(&info, &points)),
        Err(ExtensionMismatch::Watermark)
    );
}

#[test]
fn extension_numbers_count_from_one() {
    assert_eq!(ExtensionSeq::FIRST.get().get(), 1);
    assert_eq!(
        ExtensionSeq::FIRST.next().map(|seq| seq.get().get()),
        Some(2)
    );
    let last = ExtensionSeq::new(std::num::NonZeroU32::MAX);
    assert_eq!(last.next(), None);
}
