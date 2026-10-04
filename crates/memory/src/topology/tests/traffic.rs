//! Traffic announcements (`EdgeStore::announce_traffic`): every committed
//! change to a readable bucket is covered by a `Changed::Traffic` published
//! after it, at most one per coalescing interval.

use std::collections::BTreeSet;

use proptest::prelude::*;

use crosstalk_spec::derived::flow::access::AccessKind;
use crosstalk_spec::derived::flow::transmission::Route;
use crosstalk_spec::derived::flow::verdict::{Verdict, VerdictRevision};
use crosstalk_spec::events::BusEvent;
use crosstalk_spec::events::changed::Changed;
use crosstalk_spec::interfaces::l7_topology::{AccessContribution, EdgeStore};
use crosstalk_spec::support::TimeWindow;

use super::support::{COALESCE, World, contribution, plain, refit, world};
use crate::model::build::{access, agent, channel, transmission, ts, window};
use crate::support::drain;

fn span(start: u64, end: u64) -> TimeWindow {
    window(start, end).unwrap()
}

fn read(n: u64, at: u64) -> AccessContribution {
    AccessContribution {
        access: access(n),
        agent: agent(1),
        channel: channel(1),
        op: AccessKind::Read,
        at: ts(at),
    }
}

/// The traffic windows `world`'s store published since the last drain.
fn announced(world: &mut World) -> Vec<TimeWindow> {
    drain(&mut world.events)
        .into_iter()
        .filter_map(|event| match event {
            BusEvent::Changed(Changed::Traffic(window)) => Some(window),
            _ => None,
        })
        .collect()
}

/// `topology.traffic.announced-coalesced`: a change is announced once, in
/// a window covering its bucket, and announcements are at least one
/// coalescing interval apart.
#[tokio::test]
async fn new_traffic_is_announced_once_per_interval() {
    let mut world = world();
    assert_eq!(world.store.announce_traffic(ts(100)).await, Ok(None));
    world
        .store
        .apply(&plain(1, 1, 2, Route::Unobserved, 23, 4))
        .await
        .unwrap();
    assert_eq!(
        world.store.announce_traffic(ts(100)).await,
        Ok(Some(span(20, 30)))
    );
    assert_eq!(announced(&mut world), vec![span(20, 30)]);
    // Nothing changed since: nothing to announce.
    assert_eq!(world.store.announce_traffic(ts(200)).await, Ok(None));
    // The announcement at 200 announced nothing, so the interval still
    // runs from 100.
    world
        .store
        .apply(&plain(2, 1, 2, Route::Unobserved, 45, 4))
        .await
        .unwrap();
    assert!(announced(&mut world).is_empty());
    assert_eq!(
        world.store.announce_traffic(ts(300)).await,
        Ok(Some(span(40, 50)))
    );
    // Within the interval of the previous announcement: held back, then
    // announced once the interval has passed.
    world
        .store
        .apply(&plain(3, 1, 2, Route::Unobserved, 55, 4))
        .await
        .unwrap();
    assert_eq!(
        world.store.announce_traffic(ts(300 + COALESCE - 1)).await,
        Ok(None)
    );
    assert_eq!(
        world.store.announce_traffic(ts(300 + COALESCE)).await,
        Ok(Some(span(50, 60)))
    );
    assert_eq!(announced(&mut world), vec![span(40, 50), span(50, 60)]);
}

/// The window is the smallest bucket-aligned one covering every bucket
/// changed since the previous announcement, accesses included; a
/// redelivery changes nothing and announces nothing.
#[tokio::test]
async fn the_window_covers_every_bucket_changed_since_the_last_announcement() {
    let mut world = world();
    world
        .store
        .apply(&plain(1, 1, 2, Route::Unobserved, 15, 4))
        .await
        .unwrap();
    world
        .store
        .apply(&plain(2, 2, 3, Route::Unobserved, 72, 4))
        .await
        .unwrap();
    world.store.apply_access(&read(1, 33)).await.unwrap();
    assert_eq!(
        world.store.announce_traffic(ts(100)).await,
        Ok(Some(span(10, 80)))
    );
    world
        .store
        .apply(&plain(1, 1, 2, Route::Unobserved, 15, 4))
        .await
        .unwrap();
    world.store.apply_access(&read(1, 33)).await.unwrap();
    assert_eq!(world.store.announce_traffic(ts(500)).await, Ok(None));
    world.store.apply_access(&read(2, 91)).await.unwrap();
    assert_eq!(
        world.store.announce_traffic(ts(600)).await,
        Ok(Some(span(90, 100)))
    );
    assert_eq!(announced(&mut world), vec![span(10, 80), span(90, 100)]);
}

/// A re-fit's contributions are announced when the version they build is
/// activated, over every bucket of both versions; a verdict copy and a
/// dropped version announce nothing.
#[tokio::test]
async fn activation_announces_the_buckets_of_both_versions() {
    let mut world = world();
    let first = plain(1, 1, 2, Route::Unobserved, 15, 4);
    let second = plain(2, 2, 3, Route::Unobserved, 62, 4);
    world.store.apply(&first).await.unwrap();
    world.store.apply(&second).await.unwrap();
    assert_eq!(
        world.store.announce_traffic(ts(100)).await,
        Ok(Some(span(10, 70)))
    );
    // Only the first transmission is re-classified; activation still
    // changes what the second one's bucket reads as.
    let reclassified = contribution(1, 1, 2, Route::Unobserved, 15, 4, 1, Some(11));
    refit(&mut world, 200, &[11], &[reclassified]).await;
    assert_eq!(
        world.store.announce_traffic(ts(300)).await,
        Ok(Some(span(10, 70)))
    );
    world
        .store
        .judge(
            transmission(1),
            Some(Verdict::FalseDetection),
            VerdictRevision::FIRST,
        )
        .await
        .unwrap();
    assert_eq!(world.store.announce_traffic(ts(400)).await, Ok(None));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// `topology.traffic.every-change-announced`: across any sequence of
    /// applies, accesses and announcements at increasing times, every
    /// bucket a write changed lies inside the window of an announcement
    /// made after the write, or is still pending; and no two
    /// announcements are less than the coalescing interval apart.
    #[test]
    fn every_change_is_covered_by_a_later_announcement(
        steps in prop::collection::vec((0u8..3, 0u64..12, 0u64..300, 1u64..8), 1..60),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(async {
            let mut world = world();
            let mut seen_transmissions: BTreeSet<u64> = BTreeSet::new();
            let mut seen_accesses: BTreeSet<u64> = BTreeSet::new();
            let mut pending: BTreeSet<u64> = BTreeSet::new();
            let mut now = 0u64;
            let mut last: Option<u64> = None;
            for (kind, n, at, gap) in steps {
                now += gap;
                match kind {
                    0 => {
                        let one = plain(n, n % 3 + 1, n % 3 + 2, Route::Unobserved, at, 1);
                        world.store.apply(&one).await.unwrap();
                        if seen_transmissions.insert(n) {
                            pending.insert(at - at % 10);
                        }
                    }
                    1 => {
                        world.store.apply_access(&read(n, at)).await.unwrap();
                        if seen_accesses.insert(n) {
                            pending.insert(at - at % 10);
                        }
                    }
                    _ => {
                        if let Some(window) = world.store.announce_traffic(ts(now)).await.unwrap() {
                            if let Some(previous) = last {
                                prop_assert!(now >= previous + COALESCE);
                            }
                            last = Some(now);
                            for bucket in &pending {
                                prop_assert!(
                                    window.contains(ts(*bucket)) && window.contains(ts(bucket + 9)),
                                    "bucket {bucket} outside {window:?}"
                                );
                            }
                            prop_assert!(!pending.is_empty());
                            pending.clear();
                        } else {
                            prop_assert!(pending.is_empty() || last.is_some_and(|previous| now < previous + COALESCE));
                        }
                    }
                }
            }
            Ok(())
        })?;
    }
}
