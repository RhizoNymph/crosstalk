//! Change notifications: which stored entity a surface query returns has
//! changed, by id only.
//!
//! The store that owns an entity publishes [`Changed`] after every committed
//! change to it, whichever component or action made the change, and never
//! before the change is visible to the queries that read that store. The
//! live feed (L8) turns each one into a `UiEvent`, and the UI re-queries.
//! Because a notification carries no state, notifications for one entity
//! may arrive in any order or more than once: the re-query after the last
//! one returns the stored state.
//!
//! | Variant | Published by | After |
//! | --- | --- | --- |
//! | `Alert` | L6 alert store | open, deduplicate, suppress (sanction, rule disabled, false detection), acknowledge, resolve (`AlertActions`) |
//! | `Channel` | L5 `ChannelRegistry`, `ChannelTraffic` | discovery, declaration (config), a new resource, every detection change set by `set_detection` (observed, candidate, active, dormant, unused), a confirmation that changes the channel's listing (`ListingKey`: a first confirmation, or one after dormancy), a recorded policy decision (config or `PolicyChanged`), a promotion: the promoted channel and every channel it superseded ([`Changed::promotion`]); not a confirmation that only advances `last_transmission`, which `Traffic` announces |
//! | `Agent` | L3 agent store (`AgentLifecycle`, `IdentityResolver`) | creation (traffic or config), a state change, new evidence, a merge (source, target and every agent it repointed), an unmerge (the source, the agent it was merged into, every restored agent), a rename (label set or cleared) |
//! | `Rule` | L6 `AlertRuleStore` | create (operator or config), update, enable or disable, turning stale |
//! | `Verdict` | L5 `TransmissionVerdicts` | a verdict record appended to the transmission's log (set or withdrawn) |
//! | `Watermark` | L7 `EdgeStore` | the watermark advancing |
//! | `Traffic` | L7 `EdgeStore` (`announce_traffic`) | every committed change to an edge or access bucket of an activated version (`apply`, `apply_access`) and every switch of the active version (`activate`), coalesced: at most one per traffic coalescing interval, naming the smallest bucket-aligned window that covers every bucket changed since the store's previous `Traffic` |
//! | `TopicVersion` | L6 `TopicCatalog`, `TopicLifecycle` | a status change of that version (ready, active, superseded), and a retention change (pinned, unpinned, dropped) |
//! | `Projection` | L6 `ProjectionStore`, `ProjectionExtensions` | a projection job becoming ready or failed, an extension stored, or its frame expiring |
//!
//! A store that changes nothing (a redelivery, an `Unchanged` action)
//! publishes nothing. `Traffic` is the one notification that names a span
//! rather than an entity: traffic changes every aggregate over the buckets
//! it lands in, and a client re-queries the views whose windows meet it. Merged agents and superseded channels are not
//! resolved here: a notification names the stored id that changed, and the
//! re-query resolves it ([`crate::aliases`]).

use serde::{Deserialize, Serialize};

use crate::aggregates::topic::TopicModelVersion;
use crate::events::Subject;
use crate::ids::{AgentId, AlertId, AlertRuleId, ChannelId, ProjectionId, TransmissionId};
use crate::support::{TimeWindow, Watermark};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Changed {
    Alert(AlertId),
    Channel(ChannelId),
    Agent(AgentId),
    Rule(AlertRuleId),
    /// A verdict was set on, or withdrawn from, this transmission.
    Verdict(TransmissionId),
    /// The edge store's watermark advanced to this value.
    Watermark(Watermark),
    TopicVersion(TopicModelVersion),
    /// This stored projection job became ready or failed, gained an
    /// extension, or its frame expired.
    Projection(ProjectionId),
    /// Edge or access buckets changed: the smallest bucket-aligned window
    /// covering every bucket the edge store changed since its previous
    /// `Traffic`. It can reach closed buckets that are not final yet (a late
    /// confirmation) and, after a switch of the active version, every
    /// bucket that version holds.
    Traffic(TimeWindow),
}

impl Changed {
    pub fn subject(&self) -> Subject {
        Subject::Changed
    }

    /// What L5 publishes after a promotion commits (`ChannelPromoted`): the
    /// promoted channel, then every channel it superseded, in order. Each
    /// superseded channel changed too: it now resolves to `channel`, and
    /// its resources and alerts show under it.
    pub fn promotion(channel: ChannelId, superseded: &[ChannelId]) -> Vec<Self> {
        std::iter::once(channel)
            .chain(superseded.iter().copied())
            .map(Self::Channel)
            .collect()
    }
}
