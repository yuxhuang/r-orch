use super::JoinedHost;

pub(super) fn dispatch_live(_host: &JoinedHost) -> bool {
    // There is no tick loop behind this front.
    false
}

#[cfg(test)]
mod tests;
