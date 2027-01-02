//! R26: queued work of a lane other than the claim lane is reached although
//! another lane keeps asking. The test sets every arrival itself, so it proves an
//! order and nothing about time. It drives `Schedule`, from which `Writer::run`
//! takes its next request, and says nothing about admission: a request that finds
//! the bounded queue full is refused, not queued.

use super::*;

/// The test clock advances by this much for each transaction taken.
const TURN: Duration = Duration::from_millis(100);
const PLACES: usize = 8;
/// Far past every count below. A lane not reached by then is starved.
const LIMIT: usize = 1_000;
/// Claims are bounded by the tasks and agents there are, so a claim flood ends.
/// This one outlasts the longest wait budget, which is 5 s.
const CLAIMS: usize = 60;

/// How many transactions of `flood` are taken before the one of `waiting`. The
/// flood is queued first, and it refills each place that a taken request frees.
/// `None` when `waiting` is still queued after `LIMIT` transactions.
fn taken_ahead(waiting: Lane, flood: Lane) -> Option<usize> {
    let mut now = Instant::now();
    let mut queue = Schedule::new(PLACES);
    // Every place but one, or the single place the event lane may hold.
    for _ in 1..PLACES {
        if queue.admits(flood) {
            queue.push(flood, now, flood).expect("queue the flood");
        }
    }
    queue
        .push(waiting, now, waiting)
        .expect("queue the waiting lane");
    for ahead in 0..LIMIT {
        if queue.pop().expect("the flood keeps work queued") == waiting {
            return Some(ahead);
        }
        now += TURN;
        queue.push(flood, now, flood).expect("refill the flood");
    }
    None
}

/// `waiting` is queued, then claims keep one claim queued at every turn until
/// they end. Returns what is taken next, with newer work of the other lanes
/// queued as well.
fn taken_after_a_claim_flood(waiting: Lane) -> Option<Lane> {
    let mut now = Instant::now();
    let mut queue = Schedule::new(PLACES);
    queue
        .push(waiting, now, waiting)
        .expect("queue the waiting lane");
    for turn in 0..CLAIMS {
        queue
            .push(Lane::Claims, now, Lane::Claims)
            .expect("queue a claim");
        assert_eq!(
            queue.pop(),
            Some(Lane::Claims),
            "turn {turn}: a claim goes first while {waiting:?} waits"
        );
        now += TURN;
    }
    for other in [Lane::Entities, Lane::Events, Lane::Maintenance] {
        if other != waiting {
            queue.push(other, now, other).expect("queue newer work");
        }
    }
    queue.pop()
}

#[test]
fn no_lane_starves_under_a_flood_of_another() {
    use Lane::{Entities, Events, Maintenance};
    // A flooding request is ahead when its arrival plus its own wait budget is
    // earlier than the waiting request's deadline (R26). The waiting request
    // arrives at 0, behind seven queued requests of the flood (one for events).
    for (waiting, flood, ahead) in [
        (Entities, Events, 0),
        (Entities, Maintenance, 0),
        (Events, Entities, 14), // the 7, and 7 that arrive before 0.8 s
        (Events, Maintenance, 0),
        (Maintenance, Entities, 54), // the 7, and 47 that arrive before 4.8 s
        (Maintenance, Events, 40),   // the 1, and 39 that arrive before 4 s
    ] {
        assert_eq!(
            taken_ahead(waiting, flood),
            Some(ahead),
            "{waiting:?} under a flood of {flood:?}"
        );
    }
    // Claims go first for as long as they arrive (R26), so no progress is
    // promised under an endless claim flood. Once a finite one ends, the work
    // that waited through it is next.
    for waiting in [Entities, Events, Maintenance] {
        assert_eq!(
            taken_after_a_claim_flood(waiting),
            Some(waiting),
            "{waiting:?} after a flood of claims"
        );
    }
}
