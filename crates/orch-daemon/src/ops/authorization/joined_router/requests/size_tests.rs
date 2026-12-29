//! The size of a bound request future. It is built and measured, never polled.

use std::mem::size_of_val;
use std::sync::Arc;

use super::super::tests::{Refusing, SET, daemon_over, decoded, joined_session, owner_of};
use super::bind;
use crate::session::request_context;

/// One boxed handler at a time: what the router and the request itself keep,
/// 1,472 bytes when set. With the handlers inline it was 110,400, and a debug
/// build overflowed the 2 MiB stack of a test thread.
const CEILING: usize = 4 * 1024;

#[test]
fn a_bound_request_future_is_small_enough_for_a_two_mib_stack() {
    let refusing = Arc::new(Refusing::default());
    // Only a name: nothing here opens a project.
    let daemon = daemon_over("/invented", owner_of("/invented"), &refusing);
    let (base, _channel) = joined_session();
    let requests = bind(&base, &daemon).expect("the owner is bound to the session");
    let request = decoded(SET);
    let context = request_context(&base, request.id, &request.req, None);
    let bound = (requests.run)(requests.connection.authenticated.clone(), request, context);

    // One future serves every route, so this is the size of each request's.
    let size = size_of_val(&*bound);
    assert!(size <= CEILING, "the bound request future is {size} bytes");
    assert!(refusing.calls().is_empty());
}
