//! The present's clock: the injected clock, made non-decreasing and never
//! before the watermark.

use std::sync::Mutex;

use crate::interfaces::l8_surface::present::PresentClock;
use crate::support::{Clock, Timestamp};
use crate::tests::fixtures::{at, watermark};

/// A clock that answers the readings it was given, in order, then the last.
struct Script(Mutex<Vec<u64>>);

impl Script {
    fn new(readings: &[u64]) -> Self {
        let mut readings = readings.to_vec();
        readings.reverse();
        Self(Mutex::new(readings))
    }
}

impl Clock for Script {
    fn now(&self) -> Timestamp {
        let mut readings = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let reading = if readings.len() > 1 {
            readings.pop()
        } else {
            readings.last().copied()
        };
        at(reading.unwrap_or(0))
    }
}

/// `surface.present.now-non-decreasing`: a step back of the wall clock
/// never makes `now` go back, and `now` is never before the watermark.
#[test]
fn the_present_never_goes_back_and_never_trails_the_watermark() {
    let clock = PresentClock::new(Script::new(&[1_000, 1_500, 900, 1_600, 1_700]));
    let early = watermark(at(0));
    assert_eq!(clock.now(early), at(1_000));
    assert_eq!(clock.now(early), at(1_500));
    // The wall clock stepped back to 900: the present stays at 1,500.
    assert_eq!(clock.now(early), at(1_500));
    assert_eq!(clock.now(early), at(1_600));
    // A watermark ahead of the clock (a clock behind another node's) is
    // the present's floor.
    assert_eq!(clock.now(watermark(at(2_000))), at(2_000));
    // And the floor holds afterwards: 1,700 is earlier than 2,000.
    assert_eq!(clock.now(early), at(2_000));
}

#[test]
fn the_present_follows_a_clock_that_moves_forward() {
    let clock = PresentClock::new(Script::new(&[10, 20, 30]));
    let readings: Vec<Timestamp> = (0..3).map(|_| clock.now(watermark(at(0)))).collect();
    assert_eq!(readings, vec![at(10), at(20), at(30)]);
}
