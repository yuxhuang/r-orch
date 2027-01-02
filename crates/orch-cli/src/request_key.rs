//! Inactive resolver for the future `--request-key` option.

use std::ffi::OsString;

use orch_client::ClientError;
use orch_proto::v3::key::{InvalidKey, RequestKey};

/// Resolve and validate once, before opening any connection for the invocation.
pub(crate) fn request_key(option: Option<OsString>) -> Result<Option<RequestKey>, ClientError> {
    resolve(option, || std::env::var_os("ORCH_REQUEST_KEY"))
}

fn resolve(
    option: Option<OsString>,
    variable: impl FnOnce() -> Option<OsString>,
) -> Result<Option<RequestKey>, ClientError> {
    option
        .or_else(variable)
        .map(|raw| {
            let key = raw.into_string().map_err(|_| invalid_key())?;
            RequestKey::new(key).map_err(|_| invalid_key())
        })
        .transpose()
}

fn invalid_key() -> ClientError {
    ClientError::InvalidArguments(InvalidKey.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::ffi::OsStringExt;

    #[test]
    fn option_takes_precedence_over_the_variable() {
        let option = "fixture-option-key";
        let key = request_key(Some(option.into()))
            .expect("a valid option")
            .expect("the option was supplied");
        assert_eq!(key.as_str(), option);
        let key = resolve(Some(option.into()), || panic!("the option wins"))
            .expect("a valid option")
            .expect("the option was supplied");
        assert_eq!(key.as_str(), option);
        assert!(resolve(Some("".into()), || panic!("even an invalid option wins")).is_err());
    }

    #[test]
    fn accepts_both_length_boundaries_and_distinguishes_absence() {
        assert_eq!(resolve(None, || None).expect("absent"), None);
        for length in [16, 128] {
            let fixture = "a".repeat(length);
            let key = resolve(None, || Some(fixture.clone().into()))
                .expect("a valid variable")
                .expect("the variable is present");
            assert_eq!(key.as_str(), fixture);
        }
    }

    #[test]
    fn rejects_malformed_keys_without_echoing_them() {
        let mut non_utf8 = vec![b'a'; 16];
        non_utf8.push(0xff);
        for malformed in [
            OsString::new(),
            "x".repeat(15).into(),
            "x".repeat(129).into(),
            "fixture with space".into(),
            "fixture-has-é-accent".into(),
            OsString::from_vec(non_utf8),
        ] {
            for result in [
                resolve(Some(malformed.clone()), || None),
                resolve(None, || Some(malformed)),
            ] {
                let error = result.expect_err("an invalid key is refused");
                assert!(matches!(
                    error,
                    ClientError::InvalidArguments(message) if message == InvalidKey.to_string()
                ));
            }
        }
    }
}
