//! Projection extensions: the projection store's write and read side for
//! the settled points placed onto a ready fit
//! ([`crate::aggregates::projection::extension`]).
//!
//! ```text
//! WatermarkAdvanced ─▶ extender: for each extendable projection
//!     next = ProjectionExtensions::next_extension(id)        (number, start, room)
//!     covers = [next.starts_at, watermark.at)                (skipped when empty)
//!     sample = ProjectionSource::extension_sample(spec, covers, placed, room)
//!     fit    = ProjectionSource::embeddings(model, fit's transmissions) + the frame's coordinates
//!     xy     = LayoutFitter::place(FitModel, sample embeddings)
//!     ProjectionExtensions::extend(id, covers, frame, at)   ─▶ Changed::Projection(id)
//! ```
//!
//! The extender is the projection fitter's sibling in L6; the store checks
//! every extension against the chain (`NextExtension::check`), so a
//! redelivered or raced extender cannot store an extension twice, out of
//! order or over the room.

use crate::aggregates::projection::ProjectionParams;
use crate::aggregates::projection::extension::{
    ExtensionChainError, ExtensionInfo, ExtensionMismatch, ExtensionSeq, InvalidExtension,
    NextExtension, NotExtendable, ProjectionExtension,
};
use crate::aggregates::projection::frame::ProjectionFrame;
use crate::aggregates::topic::Embedding;
use crate::ids::{ProjectionId, TransmissionId};
use crate::paging::{ExtensionList, Page, PageRequest};
use crate::support::{TimeWindow, Timestamp};

use super::ProjectionStoreError;

/// A ready fit as placement reads it: the fitted embeddings in sample
/// order, their coordinates in the same order, and the fit's params. A
/// pure value, so placement is a function of it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FitModel<'a> {
    pub embeddings: &'a [Embedding],
    pub layout: &'a [[f32; 2]],
    pub params: ProjectionParams,
}

/// The projection store's extensions. Every write checks before it changes
/// anything: a refusal stores nothing and publishes nothing.
pub trait ProjectionExtensions {
    /// The extension `id` would take next ([`NextExtension::after_fit`],
    /// then [`NextExtension::after`] each stored one): `Ok(None)` when the
    /// projection is full. Unknown is `Unknown`; a projection that takes
    /// none is `NotExtendable`.
    fn next_extension(
        &self,
        id: ProjectionId,
    ) -> impl Future<Output = Result<Option<NextExtension>, ExtensionError>> + Send;

    /// Store the next extension of `id`: the points of `frame`, confirmed
    /// in `covers`, placed at `at`. The store builds its [`ExtensionInfo`]
    /// from the chain (number, room), `covers`, the frame's header and
    /// `at`, and refuses: a projection that takes none
    /// (`NotExtendable`), a full one (`Full`), a range that does not start
    /// where the chain is (`Chain`), an invalid record (`Invalid`: a range
    /// past the frame's watermark, no point), a frame that does not match
    /// the record (`FrameMismatch`), and a transmission the fit or an
    /// earlier extension already placed (`AlreadyPlaced`). Stores the
    /// extension and publishes `Changed::Projection(id)` in one
    /// transaction, and returns its number.
    fn extend(
        &mut self,
        id: ProjectionId,
        covers: TimeWindow,
        frame: ProjectionFrame,
        at: Timestamp,
    ) -> impl Future<Output = Result<ExtensionSeq, ExtensionError>> + Send;

    /// A page of `id`'s extensions with a number after `after` (every one
    /// when `None`), newest first. Fails as `ProjectionStore::projection`
    /// does for a projection that is unknown, not ready, failed or expired:
    /// extensions expire with the frame.
    fn extensions(
        &self,
        id: ProjectionId,
        after: Option<ExtensionSeq>,
        page: &PageRequest<ExtensionList>,
    ) -> impl Future<Output = Result<Page<ExtensionInfo, ExtensionList>, ProjectionStoreError>> + Send;

    /// Extension `seq` of `id`, its record and its points, identical on
    /// every read until the frame expires. Fails as `extensions` does, and
    /// with `UnknownExtension` for a number the projection has not stored.
    fn extension(
        &self,
        id: ProjectionId,
        seq: ExtensionSeq,
    ) -> impl Future<Output = Result<ProjectionExtension, ProjectionStoreError>> + Send;
}

/// Why an extension was not stored. Consumer-side (the extender's), so
/// none maps to a `QueryError`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtensionError {
    Store {
        reason: String,
    },
    Unknown(ProjectionId),
    NotExtendable {
        projection: ProjectionId,
        reason: NotExtendable,
    },
    /// The fit and earlier extensions used up the projection's room.
    Full(ProjectionId),
    Chain(ExtensionChainError),
    Invalid(InvalidExtension),
    FrameMismatch(ExtensionMismatch),
    /// A transmission already placed by the fit or an earlier extension.
    AlreadyPlaced {
        transmission: TransmissionId,
    },
}
