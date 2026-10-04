//! Projection extensions on the wire: the record is JSON (golden in the
//! `projections` area), decoded through its constructor; its points travel
//! as a frame, like a projection's; the number is a request.

use std::num::NonZeroU32;

use serde_json::{Value, json};

use super::super::harness::{assert_golden, assert_rejected, assert_request_golden};
use super::super::{ULID_A, id};
use super::{at, version};
use crate::aggregates::projection::ProjectionLimit;
use crate::aggregates::projection::extension::{ExtensionInfo, ExtensionParts, ExtensionSeq};
use crate::ids::ProjectionId;
use crate::paging::{Cursor, ExtensionList, Page, PageSize};
use crate::support::{NonEmpty, TimeWindow};
use crate::tests::wire::watermark;

const AREA: &str = "projections";

fn seq(n: u32) -> ExtensionSeq {
    ExtensionSeq::new(NonZeroU32::new(n).expect("non-zero"))
}

/// Extension `n` of projection A, covering `start..end` (fixture-day
/// clock times), read under the watermark at `end`, placed 30 s later.
fn extension(n: u32, start: &str, end: &str, capacity: u32, matching: u64) -> ExtensionInfo {
    let covers = TimeWindow::new(at(start), at(end)).expect("non-empty");
    let points = u32::try_from(matching.min(u64::from(capacity))).expect("small");
    ExtensionInfo::new(ExtensionParts {
        projection: id(ProjectionId::from_ulid_text, ULID_A),
        seq: seq(n),
        topic_version: version(2),
        covers,
        watermark: watermark(at(end)),
        matching,
        capacity: ProjectionLimit::new(capacity).expect("in range"),
        points,
        placed_at: crate::support::Timestamp::from_micros(at(end).as_micros() + 30_000_000),
    })
    .expect("a valid extension")
}

#[test]
fn extension_info_golden() {
    assert_golden(
        AREA,
        "extension_info",
        &extension(1, "11:00:00", "11:15:00", 1_200, 340),
    );
}

#[test]
fn extensions_page_golden() {
    let next = Cursor::from_token("ZXh0ZW5zaW9ucy0wMQ".into()).expect("URL-safe base64");
    let page: Page<ExtensionInfo, ExtensionList> = Page::more(
        PageSize::new(2).expect("a valid size"),
        NonEmpty::from_vec(vec![
            extension(3, "11:20:00", "11:25:00", 820, 15),
            extension(2, "11:15:00", "11:20:00", 860, 40),
        ])
        .expect("two extensions"),
        next,
    )
    .expect("two fit");
    assert_golden(AREA, "extensions_page", &page);
}

/// `GET /projections/{id}/extensions?after=2`: the number is a request,
/// sent bare.
#[test]
fn an_extension_number_is_a_request() {
    assert_request_golden(AREA, "extension_seq", &seq(2));
    assert_rejected::<ExtensionSeq>("0", "invalid value");
}

fn info_json(edit: impl FnOnce(&mut Value)) -> String {
    let mut json =
        serde_json::to_value(extension(1, "11:00:00", "11:15:00", 1_200, 340)).expect("encodes");
    edit(&mut json);
    json.to_string()
}

/// `canonical.wire.checked-decode`: a record decodes only through
/// `ExtensionInfo::new`.
#[test]
fn extension_records_refuse_what_their_constructor_refuses() {
    assert_rejected::<ExtensionInfo>(&info_json(|json| json["points"] = json!(339)), "WrongCount");
    assert_rejected::<ExtensionInfo>(
        &info_json(|json| {
            json["watermark"] =
                json!({"at": "2026-10-04T11:14:00.000000Z", "bucket_width": 60_000_000});
        }),
        "NotSettled",
    );
    assert_rejected::<ExtensionInfo>(
        &info_json(|json| json["placed_at"] = json!("2026-10-04T11:14:00.000000Z")),
        "WatermarkAfterPlacement",
    );
    assert_rejected::<ExtensionInfo>(
        &info_json(|json| {
            json["matching"] = json!(0);
            json["points"] = json!(0);
        }),
        "Empty",
    );
    assert_rejected::<ExtensionInfo>(
        &info_json(|json| json["frame"] = json!(null)),
        "unknown field `frame`",
    );
}
