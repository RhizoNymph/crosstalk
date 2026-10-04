//! L7 topology: edge aggregation. Consumer group `topology`, triggered by
//! `TransmissionClassified` (after analysis, so edges can be filtered by
//! topic; [`EdgeStore::apply`]) and `TopicVersionReady`
//! ([`EdgeStore::version_ready`]). After either it calls
//! [`EdgeStore::activate`], which switches queries to the new version's
//! buckets once they are complete and publishes `TopicVersionActivated`
//! from the transaction that switches. Graph and series queries resolve agents,
//! including the ids named in a filter, through the `AgentDirectory`. A
//! contribution rejected as a self-edge is a permanent outcome: its delivery
//! is acked, not retried.
//!
//! When the store's watermark advances, the store publishes
//! `WatermarkAdvanced` and `Changed::Watermark` with the new value, from the
//! transaction that makes it what graph and series queries report.
//!
//! **Traffic.** A store publishes what it decides, and new traffic is a
//! change of its buckets: every write that changes a bucket a query can
//! read records that bucket, in its transaction, as changed since the last
//! announcement (`apply` of a contribution of an activated version,
//! `apply_access` of a new access, and `activate` when it switches, which
//! changes what every bucket of the two versions reads as).
//! [`EdgeStore::announce_traffic`] publishes one `Changed::Traffic` naming
//! the smallest bucket-aligned window covering every recorded bucket, and
//! clears them, at most once per [`TrafficCoalesce`] interval. The
//! topology consumer calls it after each write it makes and at least once
//! per interval, so every change is announced within one interval of
//! being visible to `graph`, `totals`, `channel_topology`, `series`,
//! `transmissions` and `agent_traffic`, and to the surface reads built on
//! them (`overview`, `channel`, `channels`, `agents`, `agent`,
//! `topic_sizes`, `channel_resources`), whose other inputs (L5's channels
//! and resource use, L6's assignments) commit before the contribution or
//! access reaches this store. Not announced: a verdict copied by `judge`
//! (buckets hold detector output only; `Changed::Verdict` announces it), a
//! contribution of a version not yet activated (its activation does), a
//! dropped version (`Changed::TopicVersion` does), and a watermark advance
//! (`Changed::Watermark` does).
//!
//! A series query is a graph query cut into steps: for the same window,
//! weighting, filter and topic version, the sum of every series value is the
//! graph's [`TopologyGraph::total`], and grouped by edge each series sums to
//! that edge's stat in the graph.
//!
//! **Verdicts are subtracted at query time.** Buckets hold detector output
//! only: a verdict never rewrites a bucket, so it never makes a settled
//! bucket unsettled and an `Include` query never depends on verdicts. The
//! store also consumes `VerdictSet` ([`EdgeStore::judge`]) into its own copy
//! of each transmission's current verdict. A query with
//! `FalseDetections::Exclude` reads the buckets as an `Include` query would
//! and subtracts the stored contributions of the transmissions it holds as
//! `FalseDetection` that the rest of the filter admits, per edge and step,
//! in one snapshot; the drill-down skips their rows. A verdict that changes
//! after aggregation is therefore reflected by the next query that starts
//! after `judge` returns, in every window, with nothing to rebuild.
//! Verdicts are operator judgement, not detector data: an `Exclude` result
//! is as of the verdicts the store held when it ran and has no settling
//! point.
//!
//! **Retention.** Activation drops nothing. A version's buckets and stored
//! contributions are deleted only on `TopicVersionDropped`
//! ([`EdgeStore::drop_version`]), which the topic catalog publishes when
//! retention marks the version dropped
//! ([`crate::aggregates::retention`]). A query reading a version either
//! sees all of its buckets or fails with `Version(NotRetained)`.
//!
//! **Watermark.** The topology consumer recomputes the watermark from a
//! [`FrontierSource`] at least once per bucket width
//! ([`EdgeStore::advance_watermark`]); the store publishes
//! `WatermarkAdvanced` each time it strictly advances, from the transaction
//! that persists it. Readers outside L7 that date their own results by the
//! watermark (the projection source's sample) read it through
//! [`WatermarkRead`]. Once a watermark is
//! exposed, no bucket of a version that has been activated whose window ends
//! at or before it changes: `apply` refuses such a contribution with
//! `LateContribution`, which signals a frontier that broke its contract and
//! is logged at error and dead-lettered. Graph, totals, series and
//! transmission queries read the watermark before their data and return it
//! with the result ([`Watermarked`]); see [`crate::aggregates::watermark`].
//!
//! **Topic version.** Graph, series and edge-transmission queries read the
//! buckets and contributions of one version: the filter's selector resolved
//! with [`TopicVersionSelector::resolve`] against the `TopicCatalog`'s
//! history, with `retained` true for the versions whose buckets this store
//! still holds (every version retention has not dropped). `Current` is the
//! catalog's active version; the store activates a version before the
//! catalog marks it active, so that version is always retained here. A
//! filter listing topics outside the resolved version fails with
//! `TopicsNotInVersion`. Every response reports the resolved version.
//!
//! Accesses: the same consumer counts every `AccessRecorded` into an
//! [`AccessEdge`] bucket (`EdgeStore::apply_access`), so the channel-centred
//! view ([`EdgeStore::channel_topology`]) shows writes nobody has read yet.
//!
//! Read-time resolution: every query resolves stored agent ids through the
//! `AgentDirectory` and stored channel ids (in routes and access buckets)
//! through the `ChannelDirectory`, including the ids a filter names, then
//! sums what became equal. Graph responses describe their nodes
//! ([`crate::aggregates::node`]) from the agent store, L3's `ClaimStore` and
//! the channel registry, read at query time through [`NodeFacts`], a
//! synchronous cache kept current from L3's and L5's events (as
//! `AgentDirectory` is from the merge events).
//!
//! Implementations: `TimescaleEdgeStore` (continuous aggregates),
//! `InMemoryEdgeStore` (tests).

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::time::Duration;

use crate::aggregates::access::{AccessEdge, BipartiteGraph};
use crate::aggregates::agents::AgentTraffic;
use crate::aggregates::edge::{
    EdgeKey, EdgeSelector, EdgeTotals, EdgeTransmissionPage, TopologyFilter, TopologyGraph,
    Weighting,
};
#[cfg(doc)]
use crate::aggregates::filter::TopicVersionSelector;
use crate::aggregates::filter::VersionUnavailable;
use crate::aggregates::node::{CanonicalOriginKind, CanonicalStateKind};
use crate::aggregates::series::{BucketWidth, SeriesGrid, SeriesGrouping, TopologySeries};
use crate::aggregates::topic::TopicModelVersion;
use crate::aggregates::watermark::{PipelineFrontier, Watermark, Watermarked};
use crate::derived::flow::access::AccessKind;
use crate::derived::flow::channel::detection::DetectionKind;
use crate::derived::flow::channel::policy::PolicyKind;
use crate::derived::flow::transmission::{Classification, Route};
use crate::derived::flow::verdict::{Observed, Verdict, VerdictRevision};
use crate::events::insight::ClassificationCause;
use crate::ids::{AccessId, AgentId, ChannelId, TopicId, TransmissionId};
use crate::observed::agent::{AgentLabel, ClaimSet};
use crate::paging::{EdgeTransmissionList, PageRequest};
use crate::support::{NonBlank, TimeWindow, Timestamp};

/// One classified transmission, as the edge store counts it: a
/// `TransmissionClassified` event's fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeContribution {
    pub transmission: TransmissionId,
    pub from: AgentId,
    pub to: AgentId,
    pub route: Route,
    pub at: Timestamp,
    pub matched_bytes: NonZeroU64,
    pub classification: Classification,
    /// Why it was classified. A `Refit` classification counts toward
    /// activating its version ([`EdgeStore::activate`]); a `Confirmation`
    /// never does.
    pub cause: ClassificationCause,
}

/// What [`EdgeStore::activate`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activation {
    /// Queries now read `version`; `previous` is what they read before.
    /// `TopicVersionActivated { version, previous }` was published.
    Switched {
        version: TopicModelVersion,
        previous: TopicModelVersion,
    },
    /// Not yet: the version's `TopicVersionReady` has not arrived, or fewer
    /// refit-classified transmissions than it counts have been processed.
    Pending,
    /// Already active, or older than the active version.
    Ignored,
}

/// One recorded access, as the edge store counts it: an `AccessRecorded`
/// event's access and channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccessContribution {
    pub access: AccessId,
    pub agent: AgentId,
    pub channel: ChannelId,
    pub op: AccessKind,
    pub at: Timestamp,
}

/// How often, at most, an edge store announces traffic
/// ([`EdgeStore::announce_traffic`]): config `topology.traffic_coalesce`,
/// checked by `LiveConfig::new` to be shorter than the live feed's
/// heartbeat. Never zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TrafficCoalesce(Duration);

/// A zero coalescing interval, which would announce every write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZeroCoalesce;

impl TrafficCoalesce {
    pub fn new(interval: Duration) -> Result<Self, ZeroCoalesce> {
        if interval.is_zero() {
            Err(ZeroCoalesce)
        } else {
            Ok(Self(interval))
        }
    }

    pub fn as_duration(self) -> Duration {
        self.0
    }

    /// Whether an announcement at `now` is allowed after the previous one
    /// at `previous`: at least one interval later, or there was none.
    pub fn allows(self, previous: Option<Timestamp>, now: Timestamp) -> bool {
        previous.is_none_or(|previous| {
            let micros = u64::try_from(self.0.as_micros()).unwrap_or(u64::MAX);
            now.as_micros() >= previous.as_micros().saturating_add(micros)
        })
    }
}

pub trait EdgeStore {
    /// Idempotent on (`transmission`, classification version). Returns the
    /// bucket it landed in, or `SelfEdge` if sender and reader are the same
    /// agent. A new contribution of an activated version records its bucket
    /// for the next traffic announcement ([`EdgeStore::announce_traffic`]). Returns `LateContribution` and changes nothing when the
    /// classification version has been activated and the bucket ends at or
    /// before the exposed watermark, and `VersionNotRetained` for a dropped
    /// version. A `Refit` contribution that is applied, already applied or
    /// a self-edge counts as processed toward its version's activation.
    fn apply(
        &mut self,
        contribution: &EdgeContribution,
    ) -> impl Future<Output = Result<EdgeKey, EdgeError>> + Send;

    /// Record `transmission`'s verdict at `revision` in the store's verdict
    /// copy (`CurrentVerdict::observe`), whether or not the transmission has
    /// been applied yet. Changes no bucket. Idempotent, and a revision not
    /// newer than the one held is `Stale` and changes nothing.
    fn judge(
        &mut self,
        transmission: TransmissionId,
        verdict: Option<Verdict>,
        revision: VerdictRevision,
    ) -> impl Future<Output = Result<Observed, EdgeError>> + Send;

    /// `TopicVersionReady` for `version` arrived, counting `transmissions`.
    /// The first count received is kept: a redelivery changes nothing.
    /// `VersionNotRetained` for a dropped version.
    fn version_ready(
        &mut self,
        version: TopicModelVersion,
        transmissions: u64,
    ) -> impl Future<Output = Result<(), EdgeError>> + Send;

    /// Switch queries to `version` once its buckets are complete: its
    /// `TopicVersionReady` has arrived and the store has processed (applied,
    /// or rejected as a self-edge) as many distinct transmissions classified
    /// under it with cause `Refit` as the event counts. Classifications
    /// under it with cause `Confirmation`, which follow the event, do not
    /// count. `Switched` publishes `TopicVersionActivated` from the
    /// transaction that switches and records every bucket of `version` and
    /// of the version it replaces for the next traffic announcement;
    /// `Pending` (not complete yet) and `Ignored` (a version not newer than
    /// the active one) change nothing.
    /// `VersionNotRetained` for a dropped version. Drops nothing: see
    /// [`EdgeStore::drop_version`].
    fn activate(
        &mut self,
        version: TopicModelVersion,
    ) -> impl Future<Output = Result<Activation, EdgeError>> + Send;

    /// Delete every bucket and stored contribution of `version`, on
    /// `TopicVersionDropped`. The version is marked dropped before any row
    /// is deleted, so from then on every query naming it returns
    /// `VersionNotRetained` rather than part of its buckets. Idempotent.
    /// Refuses the active version or a newer one with `VersionInUse` and
    /// deletes nothing.
    fn drop_version(
        &mut self,
        version: TopicModelVersion,
    ) -> impl Future<Output = Result<(), EdgeError>> + Send;

    /// The exposed watermark. Persisted with the buckets, so it never moves
    /// back, restarts included. Starts at the epoch.
    fn watermark(&self) -> impl Future<Output = Result<Watermark, EdgeQueryError>> + Send;

    /// Recompute the watermark as `Watermark::settled(frontier, timing,
    /// bucket_width)` and expose it if it is later than the exposed one.
    /// Returns the new watermark when it advanced, after persisting it and
    /// publishing `WatermarkAdvanced` and `Changed::Watermark` from the same
    /// transaction. Never lowers the exposed watermark.
    fn advance_watermark(
        &mut self,
        frontier: PipelineFrontier,
    ) -> impl Future<Output = Result<Option<Watermark>, EdgeError>> + Send;

    /// Announce the traffic recorded since the previous announcement:
    /// when a bucket has changed since then and `now` is at least the
    /// store's [`TrafficCoalesce`] interval after the previous announcement
    /// (or there was none), publish one `Changed::Traffic` naming the
    /// smallest bucket-aligned window covering every changed bucket, clear
    /// them and remember `now`, all in one transaction, and return the
    /// window. `None`, changing nothing, when nothing changed or the
    /// interval has not passed. The recorded buckets persist with the
    /// buckets, so a restart loses no announcement.
    fn announce_traffic(
        &mut self,
        now: Timestamp,
    ) -> impl Future<Output = Result<Option<TimeWindow>, EdgeError>> + Send;

    /// Count one access into its bucket (agent and channel as recorded,
    /// `op`, the bucket holding `at`) and return the bucket after the apply.
    /// Idempotent on `access`: a redelivered access changes nothing and
    /// returns the bucket as it is. A new access records its bucket for the
    /// next traffic announcement. A write: fails with `EdgeError`.
    fn apply_access(
        &mut self,
        access: &AccessContribution,
    ) -> impl Future<Output = Result<AccessEdge, EdgeError>> + Send;

    /// The graph over canonical agents: edges resolved, summed, filtered and
    /// shared, and one node per endpoint and ancestor
    /// (`TopologyGraph::new` accepts it), with the watermark read before
    /// its buckets. Fails with `UnalignedWindow` for a window not on bucket
    /// boundaries.
    fn graph(
        &self,
        window: TimeWindow,
        weighting: Weighting,
        filter: &TopologyFilter,
    ) -> impl Future<Output = Result<Watermarked<TopologyGraph>, EdgeQueryError>> + Send;

    /// What `graph` counts for the same window and filter, without nodes,
    /// edges or shares: exactly [`EdgeTotals::of`] of `graph`'s value, with
    /// the watermark read before the buckets. Cheaper than `graph`: no node
    /// metadata is read and nothing is returned per edge. Fails like
    /// `graph`.
    fn totals(
        &self,
        window: TimeWindow,
        filter: &TopologyFilter,
    ) -> impl Future<Output = Result<Watermarked<EdgeTotals>, EdgeQueryError>> + Send;

    /// The channel-centred graph: access buckets in `window` with agents and
    /// channels resolved, filtered by [`TopologyFilter::admits_access`] and
    /// summed per (agent, channel, op), with shares over all of them; the
    /// transmission edges exactly as `graph` returns them for the same
    /// window, weighting and filter, under the same topic version; nodes for
    /// every agent and channel they name (`BipartiteGraph::new` holds). The
    /// watermark ([`EdgeStore::watermark`]) is read before the buckets, as
    /// for `graph`: access and transmission buckets are both keyed by event
    /// time. Fails like `graph` (`UnalignedWindow`, the topic version's
    /// errors).
    ///
    /// [`TopologyFilter::admits_access`]: crate::aggregates::filter::TopologyFilter::admits_access
    fn channel_topology(
        &self,
        window: TimeWindow,
        weighting: Weighting,
        filter: &TopologyFilter,
    ) -> impl Future<Output = Result<Watermarked<BipartiteGraph>, EdgeQueryError>> + Send;

    /// The applied contributions behind one edge: those `graph` counts into
    /// the edge (`from`, `to`, `route`) for the same window and filter, one
    /// row per transmission, newest `Confirmed::at` first, each with the
    /// store's copy of its current verdict. The window must be
    /// bucket-aligned, as for `graph` (`UnalignedWindow` otherwise), so a
    /// drill-down lists exactly what an edge of a graph over the same
    /// window counts and its watermark settles whole buckets. The first
    /// page resolves the filter's topic version and its cursor pins it; if
    /// that version's contributions are dropped mid-traversal, the next
    /// page fails with `Version(NotRetained)`. Each page carries the
    /// watermark read before it.
    fn transmissions(
        &self,
        edge: &EdgeSelector,
        window: TimeWindow,
        filter: &TopologyFilter,
        page: &PageRequest<EdgeTransmissionList>,
    ) -> impl Future<Output = Result<Watermarked<EdgeTransmissionPage>, EdgeQueryError>> + Send;

    /// The traffic of each listed agent's canonical agent in `window`,
    /// keyed by the id listed: for canonical agent `a`, the sums of the
    /// transmissions of the edges into and out of `a` that `graph` returns
    /// for the same window and `TopologyFilter::default()` (active version,
    /// every route and topic, false detections included, self-edges after
    /// resolving merges dropped), so they equal `a`'s node counts in that
    /// graph, and zero when it has no node there. Unknown agents count
    /// zero. The watermark is read before the buckets, as for `graph`.
    /// Fails like `graph` (`UnalignedWindow`, the active version's errors).
    ///
    /// A `BTreeMap`, so the map has one order: ascending id, which is also
    /// ascending ULID text, the order its keys take when it is encoded.
    fn agent_traffic(
        &self,
        window: TimeWindow,
        agents: &[AgentId],
    ) -> impl Future<Output = Result<Watermarked<BTreeMap<AgentId, AgentTraffic>>, EdgeQueryError>> + Send;

    /// The width of every bucket in this store. Graph windows and series
    /// grids must be aligned to it.
    fn bucket_width(&self) -> BucketWidth;

    /// One series per group of `grouping`, one value per grid point: the
    /// stat under `weighting` summed over that step, counted exactly as
    /// [`EdgeStore::graph`] counts it over the step's window, under the same
    /// resolved topic version (grouped by topic, one series per topic of
    /// that version). Fails with `BucketWidthMismatch` when the grid was
    /// built for another width. The watermark is read before the buckets.
    fn series(
        &self,
        grid: SeriesGrid,
        weighting: Weighting,
        grouping: SeriesGrouping,
        filter: &TopologyFilter,
    ) -> impl Future<Output = Result<Watermarked<TopologySeries>, EdgeQueryError>> + Send;
}

/// Where the topology consumer learns how far the pipeline has progressed.
///
/// `oldest_pending` is the earliest event time among:
///
/// - exchanges in flight at the proxy (started, not yet published as
///   `ExchangeCaptured`): their `started_at`;
/// - deliveries not yet acked (pending, retrying or dead-lettered) in the
///   consumer groups `reconstruct`, `provenance`, `flow`, `analyze` and
///   `topology`: the `started_at` of the exchange an exchange, delta, span or
///   content-match event derives from (for a content match, the reader
///   exchange), `Access::at` for an access, and `Confirmed::at` for a
///   transmission event. `TransmissionClassified` with cause `Refit` is left
///   out: it builds a version that is not active yet, and activation waits
///   for all of it.
///
/// `ticked_through` is the earliest last-processed tick among the flow
/// correlator shards.
///
/// This bounds what can still reach a bucket because every consumer on the
/// path acks a delivery only after publishing the events it derives from it,
/// and the correlator's own held state is bounded by `settle_after`.
///
/// Implementations: `PgFrontierSource` (the transport's delivery and
/// dead-letter tables, the shards' tick checkpoints and the proxy's
/// in-flight registry), `ManualFrontier` (tests).
pub trait FrontierSource {
    fn frontier(&self) -> impl Future<Output = Result<PipelineFrontier, EdgeError>> + Send;
}

/// What a graph node says about a canonical agent before its counts: read
/// at query time from L3 (the agent record and its claims).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentFacts {
    pub label: Option<AgentLabel>,
    pub state: CanonicalStateKind,
    /// The parent as stored; the edge store resolves it.
    pub parent: Option<AgentId>,
    /// The claims of the agent and every agent merged into it.
    pub claims: ClaimSet,
}

/// What a channel node says about a canonical channel: read at query time
/// from L5's registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelFacts {
    pub label: Option<String>,
    pub origin: CanonicalOriginKind,
    pub detection: DetectionKind,
    pub policy: PolicyKind,
    pub locator_summary: NonBlank,
}

/// The node facts the edge store's graphs describe their nodes with
/// ([`crate::aggregates::node`]). Synchronous, like `AgentDirectory`: an
/// implementation is a cache kept current from L3's and L5's events
/// (`AgentSeen`, `AgentRenamed`, merges, `Changed::Agent`, channel events,
/// `Changed::Channel`), so the edge store reads it inside its own
/// transaction.
pub trait NodeFacts {
    /// `canonical`'s facts; `None` for an agent the cache has not seen, which
    /// the graph draws as a provisional top-level agent with no label or
    /// claims.
    fn agent(&self, canonical: AgentId) -> Option<AgentFacts>;

    /// `canonical`'s facts; `None` for a channel the cache has not seen,
    /// which the graph draws as a discovered, observed, unreviewed channel
    /// summarized by its id.
    fn channel(&self, canonical: ChannelId) -> Option<ChannelFacts>;
}

/// L7's exposed watermark, for readers outside L7 that date what they read
/// by it (the projection source's `Sample::watermark`). Synchronous, like
/// the directories: a cache of the value the last `WatermarkAdvanced`
/// carried, which never moves back.
pub trait WatermarkRead {
    fn current_watermark(&self) -> Watermark;
}

/// Why a write (`apply`, `judge`, `version_ready`, `activate`,
/// `drop_version`, `advance_watermark`, `announce_traffic`) or the frontier
/// read failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeError {
    Store {
        reason: String,
    },
    SelfEdge,
    /// A contribution of a topic-model version retention has dropped.
    VersionNotRetained {
        version: TopicModelVersion,
    },
    /// `drop_version` of the active version or a newer one.
    VersionInUse {
        version: TopicModelVersion,
    },
    /// A contribution into a final bucket: its version has been activated
    /// and the bucket ends at or before the exposed watermark.
    LateContribution {
        bucket: TimeWindow,
        watermark: Watermark,
    },
}

/// Why a read (`graph`, `totals`, `series`, `transmissions`, `watermark`)
/// failed. A dropped version is `Version(NotRetained)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeQueryError {
    Store {
        reason: String,
    },
    /// The window is not aligned to bucket boundaries.
    UnalignedWindow,
    /// A series grid built for a bucket width other than the store's.
    BucketWidthMismatch {
        store: BucketWidth,
        grid: BucketWidth,
    },
    Version(VersionUnavailable),
    /// The filter lists topics that are not in the resolved version.
    TopicsNotInVersion {
        version: TopicModelVersion,
        topics: Vec<TopicId>,
    },
    /// A cursor the store did not issue, or issued for another edge, window
    /// or filter.
    InvalidCursor,
}
