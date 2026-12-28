//! The saved-off check of a local dispatch (R44). A runtime built over saved
//! state asks it under the claim gate. The remote route does not ask it yet.

use orch_core::store;

use crate::joined_controls::{Origin, Refusal};

/// Whether the saved dispatch state lets a request go on to dispatch. `saved`
/// is what [`SavedDispatch::load`] answered.
///
/// A state that could not be read refuses every request: a start that cannot
/// read it dispatches nothing either. Otherwise a start that the owner asked
/// for does not need the switch, as in 1.0 and [`AdmissionPolicy`], and any
/// other needs a saved on. A state that was never saved is off.
///
/// [`SavedDispatch::load`]: crate::maintenance::dispatch::SavedDispatch::load
/// [`AdmissionPolicy`]: crate::scheduler::stored::AdmissionPolicy
fn admits(saved: &store::Result<Option<bool>>, asked_by_owner: bool) -> bool {
    match saved {
        Ok(state) => asked_by_owner || *state == Some(true),
        Err(_) => false,
    }
}

/// What a start of `origin` is refused with over `saved`; `None` lets it go on.
///
/// The request's `explicit` selects task statuses and is no origin: only the
/// owner's own entry passes [`Origin::Owner`].
pub(crate) fn refusal(saved: &store::Result<Option<bool>>, origin: Origin) -> Option<Refusal> {
    if saved.is_err() {
        return Some(Refusal::Unreadable);
    }
    match origin {
        Origin::Automatic => (!admits(saved, false)).then_some(Refusal::SwitchedOff),
        Origin::Owner => (!admits(saved, true)).then_some(Refusal::SwitchedOff),
        // No book holds a batch here, so none is the active one.
        Origin::Batch(_) => Some(Refusal::Interrupted),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::StoreError;

    #[test]
    fn only_a_saved_on_admits_a_request_that_is_not_explicit() {
        assert!(admits(&Ok(Some(true)), false));
        assert!(!admits(&Ok(Some(false)), false));
        assert!(!admits(&Ok(None), false));
        assert!(!admits(&Err(StoreError::Unrepresentable), false));
    }

    #[test]
    fn an_explicit_launch_needs_a_readable_state_and_not_a_saved_on() {
        assert!(admits(&Ok(Some(true)), true));
        assert!(admits(&Ok(Some(false)), true));
        assert!(admits(&Ok(None), true));
        assert!(!admits(&Err(StoreError::Unrepresentable), true));
    }

    #[test]
    fn a_saved_off_refuses_the_automatic_start_and_not_the_owners() {
        for saved in [Ok(Some(false)), Ok(None)] {
            assert_eq!(
                refusal(&saved, Origin::Automatic),
                Some(Refusal::SwitchedOff)
            );
            assert_eq!(refusal(&saved, Origin::Owner), None);
        }
        for origin in [Origin::Automatic, Origin::Owner] {
            assert_eq!(refusal(&Ok(Some(true)), origin), None);
        }
    }

    #[test]
    fn an_unreadable_state_refuses_every_origin() {
        let saved = Err(StoreError::Unrepresentable);
        for origin in [Origin::Automatic, Origin::Owner, Origin::Batch(1)] {
            assert_eq!(refusal(&saved, origin), Some(Refusal::Unreadable));
        }
    }

    #[test]
    fn a_batch_that_no_book_holds_does_not_start() {
        for saved in [Ok(Some(true)), Ok(Some(false))] {
            assert_eq!(
                refusal(&saved, Origin::Batch(1)),
                Some(Refusal::Interrupted)
            );
        }
    }
}
