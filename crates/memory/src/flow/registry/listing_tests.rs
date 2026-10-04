//! Channel listing changes caused by traffic: what a confirmation
//! announces.

use crosstalk_spec::derived::flow::channel::detection::TrafficDetection;
use crosstalk_spec::events::BusEvent;
use crosstalk_spec::events::changed::Changed;
use crosstalk_spec::ids::TransmissionId;
use crosstalk_spec::interfaces::l5_flow::channels::{ChannelTraffic, DetectionUpdate};
use crosstalk_spec::support::Change;

use super::model::channel;
use super::tests::{at, discover, registry, stored};
use crate::support::drain;

/// `flow.channel.listing-change-announced`: a confirmation announces its
/// channel exactly when it changes the channel's listing (a first
/// confirmation, or one after dormancy), not when it only advances
/// `last_transmission`.
#[tokio::test]
async fn a_confirmation_announces_only_a_listing_change() {
    let (mut registry, mut events) = registry().await;
    discover(&mut registry, 0, 0).await;
    drain(&mut events);
    let announced =
        |events: Vec<BusEvent>| events == vec![BusEvent::Changed(Changed::Channel(channel(0)))];
    let first = TransmissionId::from_ulid(0x7B01);
    assert_eq!(
        registry.confirm(channel(0), first, at(300)).await,
        Ok(channel(0))
    );
    assert!(
        announced(drain(&mut events)),
        "observed to active is a listing change"
    );
    let next = TransmissionId::from_ulid(0x7B02);
    assert_eq!(
        registry.confirm(channel(0), next, at(400)).await,
        Ok(channel(0))
    );
    assert_eq!(
        drain(&mut events),
        Vec::new(),
        "only last_transmission advanced"
    );
    assert_eq!(
        stored(&registry, channel(0)).await.origin.traffic(),
        Some(&TrafficDetection::Active {
            since: at(300),
            last_transmission: next
        })
    );
    assert_eq!(
        registry
            .set_detection(
                channel(0),
                DetectionUpdate::Traffic(TrafficDetection::Dormant {
                    since: at(900),
                    last_transmission: next,
                }),
            )
            .await,
        Ok(Change::Applied)
    );
    assert!(announced(drain(&mut events)));
    let after = TransmissionId::from_ulid(0x7B03);
    assert_eq!(
        registry.confirm(channel(0), after, at(1_000)).await,
        Ok(channel(0))
    );
    assert!(
        announced(drain(&mut events)),
        "dormant to active is a listing change"
    );
}
