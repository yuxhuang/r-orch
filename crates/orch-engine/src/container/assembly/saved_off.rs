//! The saved-off check meant for the front of a joined dispatch (R44). Nothing
//! asks it yet, so a saved off refuses no request.

use orch_core::store;

/// Whether the saved dispatch state lets a request go on to dispatch. `saved`
/// is what [`SavedDispatch::load`] answered.
///
/// A state that could not be read refuses every request: a start that cannot
/// read it dispatches nothing either. Otherwise an explicit launch does not
/// need the switch, as in 1.0 and [`AdmissionPolicy`], and any other request
/// needs a saved on. A state that was never saved is off.
///
/// [`SavedDispatch::load`]: crate::maintenance::dispatch::SavedDispatch::load
/// [`AdmissionPolicy`]: crate::scheduler::stored::AdmissionPolicy
pub(super) fn admits(saved: &store::Result<Option<bool>>, explicit: bool) -> bool {
    match saved {
        Ok(state) => explicit || *state == Some(true),
        Err(_) => false,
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
}
