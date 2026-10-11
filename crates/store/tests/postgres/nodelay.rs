//! A statement larger than one TCP segment costs about one round trip: the
//! sockets are `TCP_NODELAY` (vendor/README.md). Without it, Nagle holds
//! back the tail of the split message until the server acknowledges the
//! head, and the server delays that ACK (about 40 ms) while it waits for
//! the rest of the message.

use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};

use crate::{Failure, TestResult, db};

const SAMPLES: usize = 15;
/// Larger than one TCP segment, as the stores' JSON rows are.
const PAYLOAD: usize = 8 * 1024;

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort();
    samples[samples.len() / 2]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_larger_than_a_segment_costs_a_round_trip() -> TestResult {
    let Some(db) = db("a_statement_larger_than_a_segment_costs_a_round_trip").await? else {
        return Ok(());
    };
    let mut conn = PgConnection::connect_with(db.url().connect_options()).await?;
    let payload = "x".repeat(PAYLOAD);

    let mut small = Vec::with_capacity(SAMPLES);
    let mut large = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let start = Instant::now();
        sqlx::query("SELECT $1::int")
            .bind(1)
            .execute(&mut conn)
            .await?;
        small.push(start.elapsed());
        let start = Instant::now();
        sqlx::query("SELECT length($1::text)")
            .bind(&payload)
            .execute(&mut conn)
            .await?;
        large.push(start.elapsed());
    }
    let (round_trip, large) = (median(small), median(large));
    eprintln!("round trip {round_trip:?}, {PAYLOAD}-byte statement {large:?}");

    // A stall alone adds ~40 ms; allow the payload's transfer and
    // scheduling noise well under that on top of a round trip.
    let bound = round_trip * 2 + Duration::from_millis(20);
    if large > bound {
        return Err(Failure::Unexpected(format!(
            "a {PAYLOAD}-byte statement took {large:?} (median of {SAMPLES}), over {bound:?} \
             for a {round_trip:?} round trip: the split message is stalling on Nagle and \
             delayed ACK; is TCP_NODELAY set (vendor/README.md)?"
        )));
    }
    Ok(())
}
