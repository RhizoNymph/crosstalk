//! `InMemoryProjectionStore` as `ProjectionExtensions`: the chain from the
//! fit, the refusals, the room, the reads and expiry with the frame; and
//! the fake fitter's placement.

use std::num::NonZeroU32;
use std::time::Duration;

use crosstalk_spec::aggregates::filter::TopologyFilter;
use crosstalk_spec::aggregates::projection::extension::{
    ExtensionChainError, ExtensionMismatch, ExtensionSeq, InvalidExtension, NotExtendable,
};
use crosstalk_spec::aggregates::projection::frame::{FrameHeader, ProjectionFrame};
use crosstalk_spec::aggregates::projection::{
    PointRoute, ProjectedPoint, ProjectionInfo, ProjectionLimit, ProjectionParams, ProjectionSpec,
    ProjectionStatusKind,
};
use crosstalk_spec::aggregates::topic::{Embedding, TopicModelVersion};
use crosstalk_spec::events::BusEvent;
use crosstalk_spec::events::changed::Changed;
use crosstalk_spec::ids::ProjectionId;
use crosstalk_spec::interfaces::l6_analysis::extensions::{
    ExtensionError, FitModel, ProjectionExtensions,
};
use crosstalk_spec::interfaces::l6_analysis::{
    LayoutFitter, ProjectionStore, ProjectionStoreError,
};
use crosstalk_spec::paging::{PageRequest, PageSize};
use crosstalk_spec::support::Finite;

use super::support::{at, model};
use crate::analysis::fakes::FakeLayoutFitter;
use crate::analysis::projection::{InMemoryProjectionStore, ProjectionConfig};
use crate::model::build::{agent, operator, projection, transmission, watermark, window};
use crate::support::{Outbox, drain};

const RETENTION: u64 = 1_000;

fn config() -> ProjectionConfig {
    ProjectionConfig {
        lease: Duration::from_micros(100),
        frame_retention: Duration::from_micros(RETENTION),
    }
}

fn limit(n: u32) -> ProjectionLimit {
    ProjectionLimit::new(n).unwrap()
}

/// Projection `n` of `[0, window_end)`, up to 10 points.
fn job(n: u64, window_end: u64) -> ProjectionInfo {
    let params = ProjectionParams::new(limit(10), 2, 100, 7).unwrap();
    let spec = ProjectionSpec::new(
        window(0, window_end).unwrap(),
        TopologyFilter::default(),
        TopicModelVersion(0),
        params,
        model(),
    );
    ProjectionInfo::queued(projection(n), spec, operator(1), at(10))
}

fn point(n: u64, confirmed_at: u64) -> ProjectedPoint {
    ProjectedPoint {
        transmission: transmission(n),
        from: agent(1),
        to: agent(2),
        route: PointRoute::Direct,
        topic: None,
        confirmed_at: at(confirmed_at),
        x: Finite::new(0.5).unwrap(),
        y: Finite::new(-0.5).unwrap(),
    }
}

/// A frame of `id` read under the watermark at `w`, sample size `room`,
/// holding `points` of `matching`.
fn frame(
    id: ProjectionId,
    w: u64,
    room: u32,
    matching: u64,
    points: &[ProjectedPoint],
) -> ProjectionFrame {
    let header = FrameHeader {
        projection: id,
        topic_version: TopicModelVersion(0),
        watermark: watermark(w),
        limit: limit(room),
        matching,
    };
    ProjectionFrame::from_points(header, points).unwrap()
}

/// A store holding projection 1 fitted on `[0, window_end)` under the
/// watermark at 15 with transmissions 0 to 2 (room 7 left).
async fn fitted(
    window_end: u64,
) -> (
    InMemoryProjectionStore,
    tokio::sync::mpsc::UnboundedReceiver<BusEvent>,
) {
    let (outbox, events) = Outbox::channel();
    let mut store = InMemoryProjectionStore::new(config(), outbox);
    store.enqueue(job(1, window_end)).await.unwrap();
    store.claim(at(20)).await.unwrap();
    let points: Vec<_> = (0..3).map(|n| point(n, n)).collect();
    store
        .complete(
            projection(1),
            frame(projection(1), 15, 10, 3, &points),
            at(30),
        )
        .await
        .unwrap();
    (store, events)
}

fn seq(n: u32) -> ExtensionSeq {
    ExtensionSeq::new(NonZeroU32::new(n).unwrap())
}

fn page() -> PageRequest<crosstalk_spec::paging::ExtensionList> {
    PageRequest {
        size: PageSize::new(10).unwrap(),
        after: None,
    }
}

/// `analysis.projection.extension-chain` and `extension-announced`: the
/// store takes the extension the chain expects, announces the projection,
/// and reads it back exactly.
#[tokio::test]
async fn extensions_continue_the_chain_and_announce_their_projection() {
    let (mut store, mut events) = fitted(1_000).await;
    drain(&mut events);
    let first = store.next_extension(projection(1)).await.unwrap().unwrap();
    assert_eq!(
        (first.seq, first.starts_at, first.room),
        (seq(1), at(15), limit(7))
    );
    let points = [point(10, 20), point(11, 30)];
    let one = frame(projection(1), 40, 7, 2, &points);
    assert_eq!(
        store
            .extend(projection(1), window(15, 40).unwrap(), one.clone(), at(45))
            .await,
        Ok(seq(1))
    );
    assert_eq!(
        drain(&mut events),
        vec![BusEvent::Changed(Changed::Projection(projection(1)))]
    );
    let second = store.next_extension(projection(1)).await.unwrap().unwrap();
    assert_eq!(
        (second.seq, second.starts_at, second.room),
        (seq(2), at(40), limit(5))
    );
    let read = store.extension(projection(1), seq(1)).await.unwrap();
    assert_eq!(read.frame(), &one);
    assert_eq!(read.info().covers(), window(15, 40).unwrap());
    assert_eq!(read.info().placed_at(), at(45));
    let listed = store
        .extensions(projection(1), None, &page())
        .await
        .unwrap();
    assert_eq!(listed.items(), &[*read.info()]);
    let after = store
        .extensions(projection(1), Some(seq(1)), &page())
        .await
        .unwrap();
    assert!(after.items().is_empty());
    assert_eq!(
        store.extension(projection(1), seq(2)).await,
        Err(ProjectionStoreError::UnknownExtension {
            projection: projection(1),
            seq: seq(2)
        })
    );
}

/// Every refusal stores nothing and announces nothing.
#[tokio::test]
async fn an_extension_off_the_chain_or_repeating_a_point_is_refused() {
    let (mut store, mut events) = fitted(1_000).await;
    drain(&mut events);
    let id = projection(1);
    let fresh = [point(10, 20)];
    assert_eq!(
        store
            .extend(
                id,
                window(16, 40).unwrap(),
                frame(id, 40, 7, 1, &fresh),
                at(45)
            )
            .await,
        Err(ExtensionError::Chain(ExtensionChainError::Start {
            expected: at(15),
            got: at(16)
        }))
    );
    assert!(matches!(
        store
            .extend(
                id,
                window(15, 50).unwrap(),
                frame(id, 40, 7, 1, &fresh),
                at(55)
            )
            .await,
        Err(ExtensionError::Invalid(InvalidExtension::NotSettled { .. }))
    ));
    assert_eq!(
        store
            .extend(
                id,
                window(15, 40).unwrap(),
                frame(id, 40, 5, 1, &fresh),
                at(45)
            )
            .await,
        Err(ExtensionError::FrameMismatch(ExtensionMismatch::Capacity))
    );
    assert_eq!(
        store
            .extend(
                id,
                window(15, 40).unwrap(),
                frame(id, 40, 7, 1, &[point(10, 41)]),
                at(45)
            )
            .await,
        Err(ExtensionError::FrameMismatch(
            ExtensionMismatch::OutsideRange { row: 0 }
        ))
    );
    // Transmission 2 was fitted (confirmed at 2, before the range, but a
    // point is a point): placing it again is refused.
    let repeat = [point(10, 20), point(2, 25)];
    assert_eq!(
        store
            .extend(
                id,
                window(15, 40).unwrap(),
                frame(id, 40, 7, 2, &repeat),
                at(45)
            )
            .await,
        Err(ExtensionError::AlreadyPlaced {
            transmission: transmission(2)
        })
    );
    assert_eq!(
        store
            .extend(
                projection(9),
                window(15, 40).unwrap(),
                frame(projection(9), 40, 7, 1, &fresh),
                at(45)
            )
            .await,
        Err(ExtensionError::Unknown(projection(9)))
    );
    assert!(drain(&mut events).is_empty());
    assert_eq!(
        store.next_extension(id).await.unwrap().map(|next| next.seq),
        Some(seq(1))
    );
}

#[tokio::test]
async fn a_projection_takes_extensions_only_while_it_has_room_and_a_tail() {
    let (mut store, _events) = fitted(1_000).await;
    let id = projection(1);
    let points: Vec<_> = (10..17).map(|n| point(n, 20)).collect();
    assert_eq!(
        store
            .extend(
                id,
                window(15, 40).unwrap(),
                frame(id, 40, 7, 9, &points),
                at(45)
            )
            .await,
        Ok(seq(1))
    );
    assert_eq!(store.next_extension(id).await, Ok(None));
    assert_eq!(
        store
            .extend(
                id,
                window(40, 60).unwrap(),
                frame(id, 60, 1, 1, &[point(20, 50)]),
                at(65)
            )
            .await,
        Err(ExtensionError::Full(id))
    );
    // A fit of a window that ended before its watermark takes none.
    let (store, _events) = fitted(15).await;
    assert_eq!(
        store.next_extension(id).await,
        Err(ExtensionError::NotExtendable {
            projection: id,
            reason: NotExtendable::Settled
        })
    );
    let (outbox, _events) = Outbox::channel();
    let mut queued = InMemoryProjectionStore::new(config(), outbox);
    queued.enqueue(job(1, 1_000)).await.unwrap();
    assert_eq!(
        queued.next_extension(id).await,
        Err(ExtensionError::NotExtendable {
            projection: id,
            reason: NotExtendable::NotReady(ProjectionStatusKind::Queued)
        })
    );
}

/// `analysis.projection.extension-expires-with-frame`.
#[tokio::test]
async fn extensions_expire_with_the_frame() {
    let (mut store, _events) = fitted(1_000).await;
    let id = projection(1);
    store
        .extend(
            id,
            window(15, 40).unwrap(),
            frame(id, 40, 7, 1, &[point(10, 20)]),
            at(45),
        )
        .await
        .unwrap();
    store.expire(at(31 + RETENTION)).await.unwrap();
    assert_eq!(
        store.extensions(id, None, &page()).await,
        Err(ProjectionStoreError::NotRetained(id))
    );
    assert_eq!(
        store.extension(id, seq(1)).await,
        Err(ProjectionStoreError::NotRetained(id))
    );
}

/// `analysis.projection.placement-deterministic`: placement depends only on
/// the fit and the new embeddings, and moves no fitted point.
#[test]
fn the_fake_fitter_places_onto_the_nearest_fitted_point() {
    let embedding = |values: [f32; 3]| Embedding::new(model(), values.to_vec());
    let fitted = [
        embedding([1.0, 0.0, 0.0]).unwrap(),
        embedding([0.0, 1.0, 0.0]).unwrap(),
    ];
    let layout = [[1.0, 2.0], [3.0, 4.0]];
    let params = ProjectionParams::new(limit(10), 2, 100, 7).unwrap();
    let fit = FitModel {
        embeddings: &fitted,
        layout: &layout,
        params,
    };
    let new = [
        embedding([0.0, 0.6, 0.8]).unwrap(),
        embedding([0.8, 0.6, 0.0]).unwrap(),
    ];
    let placed = FakeLayoutFitter.place(fit, &new).unwrap();
    assert_eq!(placed, vec![[3.0, 4.0], [1.0, 2.0]]);
    assert_eq!(
        FakeLayoutFitter.place(fit, &new[1..]).unwrap(),
        vec![[1.0, 2.0]]
    );
    assert_eq!(layout, [[1.0, 2.0], [3.0, 4.0]]);
}
