use std::num::NonZeroU64;
use std::time::Duration;

use crate::aggregates::series::BucketWidth;
use crate::aggregates::watermark::{PipelineFrontier, Watermark, Watermarked};
use crate::derived::flow::timing::{CorrelationTiming, InvalidTiming};
use crate::events::Subject;
use crate::events::insight::InsightEvent;
use crate::aggregates::watermark::DataRevision;
use crate::support::{Blake3, OffBoundary};
use crate::support::{TimeWindow, Timestamp};
use crate::tests::fixtures::at;

fn micros(n: u64) -> Duration {
    Duration::from_micros(n)
}

/// Correlation window 1000, evidence window 100, suspected TTL 200 (µs).
fn timing() -> CorrelationTiming {
    CorrelationTiming::new(micros(1000), micros(100), micros(200)).expect("non-zero")
}

/// 50-microsecond buckets.
fn width() -> BucketWidth {
    BucketWidth::from_micros(NonZeroU64::new(50).expect("non-zero"))
}

/// A watermark at `micros` over [`width`], a boundary of it.
fn wm(micros: u64) -> Watermark {
    Watermark::new(at(micros), width()).expect("a 50 µs boundary")
}

fn frontier(ticked_through: u64, oldest_pending: Option<u64>) -> PipelineFrontier {
    PipelineFrontier {
        ticked_through: at(ticked_through),
        oldest_pending: oldest_pending.map(at),
    }
}

fn settled(ticked_through: u64, oldest_pending: Option<u64>) -> Watermark {
    Watermark::settled(frontier(ticked_through, oldest_pending), timing(), width())
}

fn window(start: u64, end: u64) -> TimeWindow {
    TimeWindow::new(at(start), at(end)).expect("start < end")
}

// ── CorrelationTiming ───────────────────────────────────────────────────────

#[test]
fn timing_rejects_zero_durations() {
    assert_eq!(
        CorrelationTiming::new(Duration::ZERO, micros(1), micros(1)),
        Err(InvalidTiming::ZeroCorrelationWindow)
    );
    assert_eq!(
        CorrelationTiming::new(micros(1), Duration::ZERO, micros(1)),
        Err(InvalidTiming::ZeroEvidenceWindow)
    );
    assert_eq!(
        CorrelationTiming::new(micros(1), micros(1), Duration::ZERO),
        Err(InvalidTiming::ZeroSuspectedTtl)
    );
}

#[test]
fn timing_places_the_lifecycle() {
    let timing = timing();
    assert_eq!(timing.correlation_window(), micros(1000));
    assert_eq!(timing.window_closes_at(at(1_000)), at(1_100));
    assert_eq!(timing.expires_at(at(1_100)), at(1_300));
    assert_eq!(timing.settle_after(), micros(300));
    assert_eq!(
        timing.expires_at(timing.window_closes_at(at(1_000))),
        at(1_000 + timing.settle_after().as_micros() as u64)
    );
}

#[test]
fn timing_saturates_at_the_largest_timestamp() {
    let timing = CorrelationTiming::new(micros(1), Duration::MAX, Duration::MAX).expect("non-zero");
    assert_eq!(timing.settle_after(), Duration::MAX);
    assert_eq!(
        timing.window_closes_at(at(5)),
        Timestamp::from_micros(u64::MAX)
    );
}

// ── Watermark::settled ──────────────────────────────────────────────────────

#[test]
fn caught_up_watermark_is_settle_after_behind_the_tick() {
    // 1000 − 300 = 700, a bucket boundary.
    assert_eq!(settled(1_000, None), wm(700));
    // 1020 − 300 = 720, rounded down to 700.
    assert_eq!(settled(1_020, None), wm(700));
    assert_eq!(settled(1_050, None), wm(750));
}

#[test]
fn pending_input_holds_the_watermark_back() {
    assert_eq!(settled(1_000, Some(650)), wm(650));
    assert_eq!(settled(1_000, Some(640)), wm(600));
    // Pending input later than the correlator's bound does not matter.
    assert_eq!(settled(1_000, Some(900)), wm(700));
}

#[test]
fn watermark_before_settle_after_is_the_epoch() {
    assert_eq!(settled(250, None), wm(0));
    assert_eq!(settled(0, Some(0)), wm(0));
}

#[test]
fn settled_watermark_is_always_a_bucket_boundary() {
    for tick in (0..2_000).step_by(7) {
        for pending in [None, Some(tick / 3), Some(tick + 11)] {
            let watermark = settled(tick, pending);
            assert!(width().is_boundary(watermark.at()));
            assert!(watermark.at() <= at(tick.saturating_sub(300)));
            if let Some(pending) = pending {
                assert!(watermark.at() <= at(pending));
            }
        }
    }
}

#[test]
fn settled_watermark_never_falls_as_the_frontier_moves_on() {
    let mut previous = settled(0, None);
    for tick in (0..3_000).step_by(13) {
        let next = settled(tick, Some(tick / 2 + 400));
        assert!(next >= previous);
        previous = next;
    }
}

// ── a checked boundary ──────────────────────────────────────────────────────

/// `canonical.watermark.on-bucket-boundary`: a watermark is built only on a
/// boundary of the width it carries.
#[test]
fn a_watermark_is_only_ever_on_a_boundary_of_its_width() {
    assert_eq!(wm(700).at(), at(700));
    assert_eq!(wm(700).bucket_width(), width());
    for off in [1, 49, 701, 749] {
        assert_eq!(
            Watermark::new(at(off), width()),
            Err(OffBoundary {
                at: at(off),
                bucket_width: width()
            })
        );
    }
    for micros in (0..2_000).step_by(3) {
        let floor = Watermark::floor(at(micros), width());
        assert!(width().is_boundary(floor.at()));
        assert!(floor.at() <= at(micros));
        assert!(at(micros).as_micros() - floor.at().as_micros() < 50);
        assert_eq!(Watermark::new(floor.at(), width()), Ok(floor));
    }
    assert_eq!(Watermark::epoch(width()), wm(0));
}

// ── finalizes and advance ───────────────────────────────────────────────────

#[test]
fn watermark_finalizes_buckets_ending_at_or_before_it() {
    let watermark = wm(700);
    assert!(watermark.finalizes(window(650, 700)));
    assert!(watermark.finalizes(window(0, 50)));
    assert!(!watermark.finalizes(window(700, 750)));
    assert!(!watermark.finalizes(window(650, 750)));
}

#[test]
fn advance_only_moves_forward() {
    let exposed = wm(700);
    assert_eq!(exposed.advance(wm(750)), Some(wm(750)));
    assert_eq!(exposed.advance(wm(700)), None);
    assert_eq!(exposed.advance(wm(650)), None);
}

#[test]
fn watermarked_carries_its_value() {
    let response = Watermarked::new(wm(700), 3_u32).expect("a response with JSON");
    assert_eq!(*response.value(), 3);
    assert_eq!(response.watermark().at(), at(700));
}

// ── revisions ───────────────────────────────────────────────────────────────

/// `surface.watermarked.revision-of-content`: a revision is the BLAKE3 of
/// the response's watermark and value as compact JSON, so two responses
/// have one revision exactly when they are equal.
#[test]
fn a_revision_is_the_digest_of_the_watermark_and_the_value() {
    let response = Watermarked::new(wm(700), vec![3_u32, 4]).expect("a response with JSON");
    let json = r#"{"watermark":{"at":"1970-01-01T00:00:00.000700Z","bucket_width":50},"value":[3,4]}"#;
    assert_eq!(response.revision().digest(), Blake3::of(json.as_bytes()));
    assert_eq!(
        Ok(response.revision()),
        DataRevision::of(wm(700), &vec![3_u32, 4])
    );
    let same = Watermarked::new(wm(700), vec![3_u32, 4]).expect("a response with JSON");
    assert_eq!(same.revision(), response.revision());
    let other_value = Watermarked::new(wm(700), vec![3_u32, 5]).expect("a response with JSON");
    let other_watermark =
        Watermarked::new(wm(750), vec![3_u32, 4]).expect("a response with JSON");
    assert_ne!(other_value.revision(), response.revision());
    assert_ne!(other_watermark.revision(), response.revision());
    assert_eq!(response.into_parts(), (wm(700), vec![3, 4]));
}

#[test]
fn a_value_with_no_json_has_no_revision() {
    // A timestamp after year 9999 has no RFC 3339 text.
    let unencodable = Timestamp::from_micros(u64::MAX);
    assert!(Watermarked::new(wm(700), unencodable).is_err());
}

#[test]
fn watermark_advanced_has_its_own_subject() {
    let event = InsightEvent::WatermarkAdvanced(wm(700));
    assert_eq!(event.subject(), Subject::WatermarkAdvanced);
}
