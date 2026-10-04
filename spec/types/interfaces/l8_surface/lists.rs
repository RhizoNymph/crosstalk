//! Filters, requests and pages for the surface's list and search queries.
//!
//! List filters follow [`AlertFilter`](super::AlertFilter): an empty list
//! does not restrict, and each filter's `matches` is its definition.

use serde::{Deserialize, Serialize};

use crate::aggregates::alert::{AlertRuleDef, RuleStatus};
use crate::aggregates::node::CanonicalOriginKind;
use crate::aggregates::topic::{Topic, TopicModelVersion};
use crate::derived::flow::channel::Channel;
use crate::derived::flow::channel::detection::DetectionKind;
use crate::paging::{Page, TopicList};
use crate::support::{NonBlank, TimeWindow};
use crate::wire::WireRequest;

use super::PolicyKind;

/// The agents list filter. It lives with the agent read models because L3
/// applies it ([`AgentReads::list`]).
///
/// [`AgentReads::list`]: crate::interfaces::l3_reconstruction::agents::AgentReads::list
pub use crate::aggregates::agents::filter::{AgentFilter, AgentText};

/// Which channels `QueryApi::channels` lists, and over what window it
/// counts their activity.
///
/// [`ChannelFilter::matches`] is the definition of which channels are
/// listed: `origin`, then `detections` (each channel's own
/// [`ChannelOrigin::detection_kind`], frozen for a superseded one) and
/// `policies` (each channel's own current policy kind; a superseded one
/// takes no decisions, so its last one stays), combined with AND. Empty
/// lists do not restrict. `window` is not part of the match: it changes the
/// counts on each row, never which rows are listed.
///
/// [`ChannelOrigin::detection_kind`]: crate::derived::flow::channel::ChannelOrigin::detection_kind
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct ChannelFilter {
    pub origin: OriginFilter,
    pub detections: Vec<DetectionKind>,
    pub policies: Vec<PolicyKind>,
    /// The window writers, readers and transmissions are counted in
    /// (`Access::at`, `Confirmed::at`); `None` counts all of them. Never
    /// restricts the rows, and never changes a row's last activity.
    pub window: Option<TimeWindow>,
}

/// A client chooses every field of the channel filter.
impl WireRequest for ChannelFilter {}

/// Everything a channel list's filter reads of a channel: its origin kind
/// (`None` once superseded), its detection kind and its current policy
/// kind. [`ChannelFilter::matches`] is [`ChannelFilter::admits`] of it, so
/// which lists hold a channel changes exactly when its key does, and the
/// registry announces every key change with `Changed::Channel`, whatever
/// caused it: config, an operator, or traffic (a first confirmation, a
/// confirmation after dormancy, a cross access, turning dormant or unused).
/// A confirmation that only advances `TrafficDetection::Active`'s
/// `last_transmission` changes no key and is not announced as a channel
/// change: L7's `Changed::Traffic` covering its bucket announces it.
///
/// HOOK(S4, channel listing): when channels gain a listing state of their
/// own (an unconfirmed channel becoming confirmed, a declaration becoming a
/// channel on its first crossing transmission), that state joins this key
/// and the channel filter, and the announcement rule above covers it with
/// no other change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ListingKey {
    pub origin: Option<CanonicalOriginKind>,
    pub detection: DetectionKind,
    pub policy: PolicyKind,
}

impl ListingKey {
    pub fn of(channel: &Channel) -> Self {
        Self {
            origin: CanonicalOriginKind::of(&channel.origin),
            detection: channel.origin.detection_kind(),
            policy: channel.policy.kind(),
        }
    }
}

/// Which origins a channel list keeps, superseded channels included or not.
///
/// One value instead of a list of origins and a separate superseded flag,
/// so "superseded channels only, but exclude superseded channels" cannot be
/// asked. Origin kinds apply to channels in force only: a superseded channel
/// was always discovered, and is selected by its variant alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum OriginFilter {
    /// Channels in force whose origin kind is listed (every origin when
    /// empty), and no superseded channel. The default.
    InForce(Vec<CanonicalOriginKind>),
    /// The same channels in force, and every superseded channel.
    WithSuperseded(Vec<CanonicalOriginKind>),
    /// Superseded channels only.
    Superseded,
}

impl Default for OriginFilter {
    fn default() -> Self {
        Self::InForce(Vec::new())
    }
}

impl OriginFilter {
    pub fn matches(&self, channel: &Channel) -> bool {
        self.admits(CanonicalOriginKind::of(&channel.origin))
    }

    /// Whether a channel of origin kind `origin` (`None` for a superseded
    /// one) is listed.
    pub fn admits(&self, origin: Option<CanonicalOriginKind>) -> bool {
        match (self, origin) {
            (Self::InForce(kinds) | Self::WithSuperseded(kinds), Some(kind)) => {
                kinds.is_empty() || kinds.contains(&kind)
            }
            (Self::Superseded, Some(_)) | (Self::InForce(_), None) => false,
            (Self::WithSuperseded(_) | Self::Superseded, None) => true,
        }
    }
}

impl ChannelFilter {
    /// Whether `channel` is listed: exactly [`ChannelFilter::admits`] of its
    /// [`ListingKey`], so a list's membership changes only when a key does.
    pub fn matches(&self, channel: &Channel) -> bool {
        self.admits(ListingKey::of(channel))
    }

    /// Whether a channel whose listing key is `key` is listed.
    pub fn admits(&self, key: ListingKey) -> bool {
        let by_detection = self.detections.is_empty() || self.detections.contains(&key.detection);
        let by_policy = self.policies.is_empty() || self.policies.contains(&key.policy);
        self.origin.admits(key.origin) && by_detection && by_policy
    }
}

/// Keeps rules whose operator-set status is listed and, when `stale` is
/// set, whose staleness ([`AlertRule::is_stale`]) equals it. Staleness is
/// separate from status, so "stale rules" is `stale: Some(true)` with any
/// statuses, and "rules that evaluate" is `[Enabled]` with `Some(false)`.
///
/// [`AlertRule::is_stale`]: crate::aggregates::alert::AlertRule::is_stale
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct AlertRuleFilter {
    pub statuses: Vec<RuleStatus>,
    pub stale: Option<bool>,
}

impl AlertRuleFilter {
    pub fn matches(&self, rule: &AlertRuleDef) -> bool {
        let by_status = self.statuses.is_empty() || self.statuses.contains(&rule.status);
        let by_staleness = self
            .stale
            .is_none_or(|stale| rule.rule().is_stale() == stale);
        by_status && by_staleness
    }
}

impl WireRequest for AlertRuleFilter {}

/// How `QueryApi::search` matches its text. The default is `Hybrid`:
/// it finds exact wording and paraphrase alike, so a search a client has
/// not tuned misses neither.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMode {
    /// Full-text only.
    Text,
    /// The text is embedded with the current model; vector similarity only.
    Semantic,
    /// Both, scored as the mean of the two.
    #[default]
    Hybrid,
}

/// A search as an operator asks for it. The surface embeds the text itself,
/// so a client never sends a vector and never needs to know the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct SearchRequest {
    pub mode: SearchMode,
    pub text: NonBlank,
}

impl WireRequest for SearchRequest {}

/// One page of a version's topics, and that version.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub struct TopicPage {
    pub version: TopicModelVersion,
    pub page: Page<Topic, TopicList>,
}
