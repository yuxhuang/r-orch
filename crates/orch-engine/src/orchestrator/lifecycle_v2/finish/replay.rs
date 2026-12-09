//! Summary preparation for lossless finish/replay.

pub(in crate::orchestrator::lifecycle_v2) fn bound_summary(text: &mut Option<String>) {
    if let Some(text) = text {
        let mut end = text.len().min(65_536);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn summary_is_bounded_in_utf8_bytes_before_a_record_is_published() {
        for text in [
            "x".repeat(65537),
            "é".repeat(32769),
            format!("{}é", "x".repeat(65535)),
        ] {
            let mut summary = Some(text.clone());
            bound_summary(&mut summary);
            let bounded = summary.unwrap();
            assert!(bounded.len() <= 65536);
            assert!(text.starts_with(&bounded));
            assert!(text[bounded.len()..].chars().next().is_some());
        }
        let mut absent = None;
        bound_summary(&mut absent);
        assert_eq!(absent, None);
        let mut empty = Some(String::new());
        bound_summary(&mut empty);
        assert_eq!(empty, Some(String::new()));
    }
}
