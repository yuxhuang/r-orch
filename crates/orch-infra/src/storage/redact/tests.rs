//! Every value here is made up. Strings that look like a well-known credential
//! are assembled at run time, so that the source holds none of them.

use orch_domain::{RunEvent, RunEventType};
use serde_json::{Value, json};

use super::*;

fn event(data: Value) -> RunEvent {
    RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: RunEventType::AgentOutput,
        data,
    }
}

/// The stored text of an event whose data is `text`.
fn stored(text: &str) -> String {
    let original = event(json!(text));
    let redacted = redact_event(&original);
    assert_eq!(redacted.timestamp, original.timestamp);
    assert_eq!(redacted.event_type, original.event_type);
    redacted.data.as_str().unwrap().to_owned()
}

/// Every mismatch of a table at once, and a second pass changes nothing.
fn assert_table(rows: &[(&str, &str)]) {
    let mut wrong = Vec::new();
    for (input, expected) in rows {
        let got = stored(input);
        if got != *expected {
            wrong.push(format!("{input:?}\n   got {got:?}\n  want {expected:?}"));
        }
        let again = stored(&got);
        if again != got {
            wrong.push(format!("not idempotent: {got:?} became {again:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

fn assert_kept(rows: &[&str]) {
    let rows: Vec<_> = rows.iter().map(|row| (*row, *row)).collect();
    assert_table(&rows);
}

#[test]
fn a_value_after_a_secret_name_is_replaced_and_the_name_stays() {
    assert_table(&[
        ("API_KEY=made-up-value", "API_KEY=[redacted]"),
        (
            r#"export SERVICE_API_KEY="made up value" && ls"#,
            r#"export SERVICE_API_KEY="[redacted]" && ls"#,
        ),
        (
            "my.service.api_key: abc123def",
            "my.service.api_key: [redacted]",
        ),
        ("X-API-KEY: abc123def", "X-API-KEY: [redacted]"),
        ("Auth-Token := 'abc123'", "Auth-Token := '[redacted]'"),
        (
            r#"{"client_secret": "abc123"}"#,
            r#"{"client_secret": "[redacted]"}"#,
        ),
        (
            r#"{"password":"abc 123\"def","user":"sam"}"#,
            r#"{"password":"[redacted]","user":"sam"}"#,
        ),
        ("db.PASSWD=abc123def;", "db.PASSWD=[redacted]"),
        ("TOKEN=12ab34cd", "TOKEN=[redacted]"),
        ("auth_token: Ab/cd+ef==", "auth_token: [redacted]"),
        (
            "CLOUD_CREDENTIALS: abc123def",
            "CLOUD_CREDENTIALS: [redacted]",
        ),
        ("credential=abc123de", "credential=[redacted]"),
        (r#""password": "12345678""#, r#""password": "[redacted]""#),
        ("PASSWORD=$made!up", "PASSWORD=[redacted]"),
        ("(token=abc123def)", "(token=[redacted]"),
        ("`TOKEN=abc123def` was set", "`TOKEN=[redacted] was set"),
        // A path after a secret name is not spared.
        (
            "APPLICATION_CREDENTIALS=/srv/example/creds.json",
            "APPLICATION_CREDENTIALS=[redacted]",
        ),
    ]);
}

#[test]
fn a_value_after_a_secret_flag_is_replaced() {
    assert_table(&[
        (
            "tool --api-key abc123def --verbose",
            "tool --api-key [redacted] --verbose",
        ),
        ("tool --token=abc123def", "tool --token=[redacted]"),
        (
            "tool --password 'a b c' run",
            "tool --password '[redacted]' run",
        ),
        (
            r#"tool --client-secret "abc 123""#,
            r#"tool --client-secret "[redacted]""#,
        ),
    ]);
}

#[test]
fn a_letter_before_the_opening_quote_belongs_to_the_value() {
    assert_table(&[
        (r#"API_KEY = f"abc123""#, r#"API_KEY = f"[redacted]""#),
        (r#"password=b'abc123'"#, r#"password=b'[redacted]'"#),
        (r#"TOKEN=$'abc123'"#, r#"TOKEN=$'[redacted]'"#),
        (r#""password": "<abc123""#, r#""password": "[redacted]""#),
    ]);
}

#[test]
fn a_value_inside_json_escaped_text_is_replaced() {
    assert_table(&[
        (
            r#"{\"api_key\":\"abc123\",\"n\":1}"#,
            r#"{\"api_key\":\"[redacted]\",\"n\":1}"#,
        ),
        (
            r#"{\"password\": \"a \\\"quoted\\\" word\"}"#,
            r#"{\"password\": \"[redacted]\"}"#,
        ),
        (
            r#"{\\\"token\\\":\\\"abc123\\\"}"#,
            r#"{\\\"token\\\":\\\"[redacted]\\\"}"#,
        ),
        (r#"run\n--token abc123def"#, r#"run\n--token [redacted]"#),
        (
            r#"{"x":"first\nTOKEN=abc123def\nnext"}"#,
            r#"{"x":"first\nTOKEN=[redacted]"}"#,
        ),
        (
            r#"{"x":"first\ntoken=abc123def\tnext"}"#,
            r#"{"x":"first\ntoken=[redacted]"}"#,
        ),
        (
            r#"first\nTOKEN=abc123def\nnext"#,
            r#"first\nTOKEN=[redacted]"#,
        ),
        (
            r#"first\ntoken=abc123def\tnext"#,
            r#"first\ntoken=[redacted]"#,
        ),
        (
            r#"{\"secret\":\"ends in a backslash\\\\\"}"#,
            r#"{\"secret\":\"[redacted]\"}"#,
        ),
    ]);
}

#[test]
fn an_authorization_header_value_is_replaced_and_the_scheme_stays() {
    assert_table(&[
        (
            "Authorization: Bearer abc.def-ghi",
            "Authorization: Bearer [redacted]",
        ),
        (
            r#"curl -H "Authorization: Bearer abc123" https://example.test"#,
            r#"curl -H "Authorization: Bearer [redacted]" https://example.test"#,
        ),
        (
            r#"{"Authorization": "Basic dXNlcjpwYXNz"}"#,
            r#"{"Authorization": "Basic [redacted]"}"#,
        ),
        (
            r#"{\"authorization\":\"bearer abc123\"}"#,
            r#"{\"authorization\":\"bearer [redacted]\"}"#,
        ),
        (
            "Proxy-Authorization=Basic abc123",
            "Proxy-Authorization=Basic [redacted]",
        ),
        (
            "Authorization: token abc123",
            "Authorization: token [redacted]",
        ),
        (
            "Authorization: ApiKey abc123",
            "Authorization: ApiKey [redacted]",
        ),
        // No scheme: the value is the credential.
        ("Authorization: madeUpValue1", "Authorization: [redacted]"),
        (
            r#"{"Authorization": "made up value"}"#,
            r#"{"Authorization": "[redacted]"}"#,
        ),
    ]);
    assert_kept(&[
        "Authorization header is required",
        "Bearer of bad news",
        "authorization: Matrix,",
        "preauthorization: made-up-value",
        "Authorization: Bearer $TOKEN",
        r#"-H "Authorization: Bearer ${TOKEN}""#,
        r#"format!("Authorization: Bearer {}", value)"#,
        "Authorization: Bearer <your-token>",
    ]);
}

/// `prefix` followed by `length` made-up characters.
fn credential(prefix: &str, length: usize) -> String {
    let body: String = "Ex4mpl3".chars().cycle().take(length).collect();
    format!("{prefix}{body}")
}

#[test]
fn a_value_with_a_well_known_prefix_is_replaced_and_the_prefix_stays() {
    let prefixes = [
        "sk-",
        "ghp_",
        "gho_",
        "ghs_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
    ];
    for prefix in prefixes {
        let token = credential(prefix, 36);
        assert_table(&[
            (
                &format!("use {token} now"),
                &format!("use {prefix}[redacted] now"),
            ),
            (
                &format!(r#"a\n{token}\n"#),
                &format!(r#"a\n{prefix}[redacted]\n"#),
            ),
            (
                &format!(r#"{{"value":"{token}"}}"#),
                &format!(r#"{{"value":"{prefix}[redacted]"}}"#),
            ),
            (
                &format!("https://example.test/keys/{token}"),
                &format!("https://example.test/keys/{prefix}[redacted]"),
            ),
        ]);
    }
    let access = format!("AKIA{}", "EXAMPLE0".repeat(2));
    assert_table(&[(&format!("id {access}."), "id AKIA[redacted].")]);
    assert_kept(&[
        "task-scheduler-for-every-single-agent",
        "risk-assessment-of-the-whole-release",
        "sk-short and ghp_short and AKIASHORT",
    ]);
}

fn pem_line(edge: &str, label: &str) -> String {
    format!("-----{edge} {label}-----")
}

#[test]
fn a_private_key_block_loses_its_body() {
    for label in [
        "PRIVATE KEY",
        "RSA PRIVATE KEY",
        "OPENSSH PRIVATE KEY",
        "PGP PRIVATE KEY BLOCK",
    ] {
        let begin = pem_line("BEGIN", label);
        let end = pem_line("END", label);
        for newline in ["\n", r#"\n"#] {
            assert_table(&[(
                &format!("key:{newline}{begin}{newline}TUFERVVQ{newline}{end}{newline}done"),
                &format!("key:{newline}{begin}[redacted]{end}{newline}done"),
            )]);
            // Cut off before its end line: nothing after the header is kept.
            assert_table(&[(
                &format!("{begin}{newline}TUFERVVQ{newline}TUFE…"),
                &format!("{begin}[redacted]"),
            )]);
        }
        assert_table(&[(
            &format!("{begin} TUFERVVQ {end}"),
            &format!("{begin}[redacted]{end}"),
        )]);
        assert_kept(&[
            &format!(r#"find("{begin}")"#),
            &format!("the {begin} header"),
        ]);
    }
    let public = format!(
        "{}\nTUFERVVQ\n{}",
        pem_line("BEGIN", "PUBLIC KEY"),
        pem_line("END", "PUBLIC KEY")
    );
    assert_kept(&[&public]);
}

#[test]
fn an_unquoted_private_key_loses_its_whole_block() {
    let begin = pem_line("BEGIN", "PRIVATE KEY");
    let end = pem_line("END", "PRIVATE KEY");
    assert_table(&[
        (
            &format!("PRIVATE_KEY={begin}\nTUFERVVQ\n{end}"),
            &format!("PRIVATE_KEY={begin}[redacted]{end}"),
        ),
        // A value that runs into the header does not hide it.
        (
            &format!("TOKEN=abc123def,{begin}\nTUFERVVQ\n{end}"),
            &format!("TOKEN=[redacted]{begin}[redacted]{end}"),
        ),
    ]);
}

#[test]
fn numbers_booleans_and_null_stay() {
    assert_kept(&[
        "max_tokens: 4096",
        r#"{"max_tokens":4096,"input_tokens":1200,"output_tokens":7}"#,
        r#"{\"max_tokens\": 4096}"#,
        "input_tokens=1200 output_tokens=7 token_count=12",
        "total_token: 12",
        "next_token: -1.5e3,",
        "password=12345678",
        r#"{"token": null, "secret": false, "password": true}"#,
        // Compact JSON has no blank after the literal.
        r#"{"next_token":15000000,"max":2}"#,
        r#"{\"auth_token\":null,\"page\":\"two\"}"#,
    ]);
}

#[test]
fn a_name_without_a_value_stays() {
    assert_kept(&[
        "the api_key is missing",
        "set TOKEN and SECRET first",
        "password:",
        "password:\nnext line",
        "TOKEN= ",
        r#"{"secret": ""}"#,
        r#"{"token": {"kind": "none"}}"#,
        r#"{"credentials": []}"#,
        "Token::Eof",
        "if token == other { token => value }",
        "token != expected",
        r#"line.starts_with("TOKEN=")"#,
        r#"let text = "TOKEN=" + value;"#,
        r#"grep "password:" notes.txt"#,
        "tool --token --verbose",
        "tool --token <TOKEN>",
    ]);
}

#[test]
fn a_reference_to_a_variable_stays() {
    assert_kept(&[
        "API_KEY=$SERVICE_API_KEY",
        r#"{"api_key": "${SERVICE_API_KEY}"}"#,
        r#"password: "$PASSWORD""#,
        "TOKEN=$(cat token.txt)",
        "RELEASE_TOKEN: ${{ secrets.RELEASE_TOKEN }}",
        "password={{ password }}",
    ]);
}

#[test]
fn only_uppercase_variable_names_are_references() {
    for value in [
        "$ecret123",
        "$Summer2024",
        "${Summer2024}",
        "$1SERVICE",
        "${1SERVICE}",
    ] {
        assert_table(&[
            (&format!("token={value}"), "token=[redacted]"),
            (
                &format!(r#"{{"password":"{value}"}}"#),
                r#"{"password":"[redacted]"}"#,
            ),
            (
                &format!(r#"{{\"password\":\"{value}\"}}"#),
                r#"{\"password\":\"[redacted]\"}"#,
            ),
        ]);
        let original = event(json!({"password": value}));
        assert_eq!(redact_event(&original).data, json!({"password": REDACTED}));
    }
}

#[test]
fn quoted_names_keep_literals_and_references() {
    for value in ["true", "false", "null", "$TOKEN_2", "${_TOKEN2}"] {
        assert_kept(&[
            &format!(r#"{{"password":"{value}"}}"#),
            &format!(r#"{{\"password\":\"{value}\"}}"#),
            &format!("token={value}; done"),
            &format!(r#"{{"password":{value}}}"#),
        ]);
        let original = event(json!({"password": value}));
        assert!(matches!(redact_event(&original), Cow::Borrowed(_)));
    }
}

#[test]
fn only_the_listed_names_hold_a_secret() {
    for name in [
        "API_KEY",
        "ACCESS_KEY",
        "SECRET_KEY",
        "PRIVATE_KEY",
        "AUTH_TOKEN",
        "ACCESS_TOKEN",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "CREDENTIAL",
        "CREDENTIALS",
        // The end of a camel case name.
        "apiKey",
        "accessKey",
        "secretKey",
        "privateKey",
        "authToken",
        "accessToken",
        "clientSecret",
        "myToken",
        "APIToken",
        // The two words written together.
        "APIKEY",
        "apikey",
        // After `_`, `-` or `.`.
        "SERVICE_API_KEY",
        "service-token",
        "self.token",
        "_password",
    ] {
        assert_table(&[
            (
                &format!("{name}=made-up-value-1"),
                &format!("{name}=[redacted]"),
            ),
            (
                &format!(r#"{{"{name}":"made-up-value-1"}}"#),
                &format!(r#"{{"{name}":"[redacted]"}}"#),
            ),
        ]);
        let original = event(json!({ name: "made-up-value-1" }));
        assert_eq!(redact_event(&original).data, json!({ name: "[redacted]" }));
    }
    for name in [
        "cache_key",
        "cacheKey",
        "sort_key",
        "public_key",
        "primaryKey",
        "Signing-Key",
        "KEY",
        "request_key",
        "mytoken",
        "MYTOKEN",
        "nosecret",
        "tokens",
        "token_count",
    ] {
        assert_kept(&[
            &format!("{name}=made-up-value-1"),
            &format!(r#"{{"{name}":"made-up-value-1"}}"#),
        ]);
        let original = event(json!({ name: "made-up-value-1" }));
        assert!(
            matches!(redact_event(&original), Cow::Borrowed(_)),
            "{name}"
        );
    }
}

#[test]
fn an_unquoted_value_is_replaced_from_eight_characters_unless_it_is_program_text() {
    assert_kept(&[
        // Fewer than eight characters.
        "token = abc1234",
        "password: hunter2",
        "tool --token abc123",
        // A bracket.
        "token = next_token()",
        "token = self.tokens[0]",
        "secret = vec![0; 32]",
        "password: Option<String>",
        "token = lookup{name}",
        "db.PASSWD=abc(123)def;",
        "(password: String)",
        // A path of names.
        "token = std::env::VAR_NAME",
        "password: super::Secret_2",
        // Letters and underscores only.
        "password: String",
        "password: SecretString,",
        "token = read_token",
        "api_key = configured_api_key;",
        "api_key = None",
        "password: undefined",
    ]);
    assert_table(&[
        ("token = abc12345", "token = [redacted]"),
        ("token = abc12345.", "token = [redacted]"),
        ("token = abc1234,", "token = [redacted]"),
        ("token=abc-----BEGINdef", "token=[redacted]"),
        ("token=abc-----BEGIN next", "token=[redacted] next"),
        ("password: letters-and-dashes", "password: [redacted]"),
        ("{TOKEN=abc12345}", "{TOKEN=[redacted]"),
        ("token = self.token", "token = [redacted]"),
        ("client_secret=%CLIENT_SECRET%", "client_secret=[redacted]"),
    ]);
}

#[test]
fn an_unquoted_value_runs_to_the_next_white_space_or_quote() {
    assert_table(&[
        ("Password = made-up-value,up", "Password = [redacted]"),
        ("token=abc123def,ghi;jkl&m=1 next", "token=[redacted] next"),
        (
            "https://example.test/cb?access_token=abc123def&state=1 ok",
            "https://example.test/cb?access_token=[redacted] ok",
        ),
        (
            r#"password=abc12345"cdefghij next"#,
            r#"password=[redacted]"cdefghij next"#,
        ),
        ("password=abc/def+gh== next", "password=[redacted] next"),
        ("password=made-up-value\tnext", "password=[redacted]\tnext"),
    ]);
    assert_kept(&[r#"the 5" pipe password=ab"cdefghij next"#]);
}

#[test]
fn an_unquoted_value_ends_with_the_string_that_stands_around_it() {
    assert_table(&[
        (
            r#"{"cmd":"run --token abc123def","password":"my secret"}"#,
            r#"{"cmd":"run --token [redacted]","password":"[redacted]"}"#,
        ),
        (
            r#"curl -H "X-Api-Key: abc123def456" https://example.test"#,
            r#"curl -H "X-Api-Key: [redacted]" https://example.test"#,
        ),
        (
            "curl -H 'X-Api-Key: abc123def456' url",
            "curl -H 'X-Api-Key: [redacted]' url",
        ),
        (
            r#"args: ["--token=abc123def"]"#,
            r#"args: ["--token=[redacted]"]"#,
        ),
        (
            r#"{\"cmd\":\"--token abc123def\",\"x\":1}"#,
            r#"{\"cmd\":\"--token [redacted]\",\"x\":1}"#,
        ),
    ]);
}

/// A long unquoted value can run over the next secret. Nothing of that one may
/// be left behind.
#[test]
fn nothing_behind_an_unquoted_value_is_left_exposed() {
    assert_table(&[
        (
            r#"TOKEN=abc123def,password="made up words" next"#,
            "TOKEN=[redacted]\"[redacted]\" next",
        ),
        (
            "token=abc123def;password: made-up-value",
            "token=[redacted] [redacted]",
        ),
        (
            "TOKEN=abc123def,--password made-up-value",
            "TOKEN=[redacted] [redacted]",
        ),
        (
            "Token=abc123def;Password = made-up-value",
            "Token=[redacted] = [redacted]",
        ),
        (
            r#"TOKEN=abc123def,"password": "made up words""#,
            r#"TOKEN=[redacted]"password": "[redacted]""#,
        ),
        // Program text is left, and the name in it is read by itself.
        (
            r#"token=f(x),password="made up words""#,
            r#"token=f(x),password="[redacted]""#,
        ),
    ]);
}

#[test]
fn a_quoted_value_is_replaced_completely() {
    assert_table(&[
        // After a quoted name it may start with a blank or a closing mark.
        (
            r#"{"password": " made up"}"#,
            r#"{"password": "[redacted]"}"#,
        ),
        (
            r#"{"password": "}made up"}"#,
            r#"{"password": "[redacted]"}"#,
        ),
        (
            r#"{\"password\":\" made up\"}"#,
            r#"{\"password\":\"[redacted]\"}"#,
        ),
        (
            r#"echo "password='\"made up'""#,
            r#"echo "password='[redacted]'""#,
        ),
        // Every line of it, when it has more than one.
        (
            "password=\"made\nup\" token=\"made up\"",
            "password=\"[redacted]\" token=\"[redacted]\"",
        ),
        (
            "password=\"made\nup value\" next",
            "password=\"[redacted]\" next",
        ),
        ("TOKEN='made\nup\n' next", "TOKEN='[redacted]' next"),
        // Cut off before its closing quote: nothing after the quote is kept.
        ("password=\"made\nup value", "password=\"[redacted]"),
        // Escaped quotes inside, and doubled ones.
        (
            r#"password="made \" up \\\" value" next"#,
            r#"password="[redacted]" next"#,
        ),
        ("password: 'made''up' next", "password: '[redacted]' next"),
        // A JSON value may stand on a later line.
        (
            "{\"password\":\n  \"made up\"}",
            "{\"password\":\n  \"[redacted]\"}",
        ),
        (
            "{\"password\"\r\n:\r\n\"made up\"}",
            "{\"password\"\r\n:\r\n\"[redacted]\"}",
        ),
        (
            r#"{\"password\":\n  \"made up\"}"#,
            r#"{\"password\":\n  \"[redacted]\"}"#,
        ),
    ]);
}

#[test]
fn a_doubled_quote_does_not_close_a_value() {
    assert_table(&[
        ("password='made'' up' next", "password='[redacted]' next"),
        (
            r#"password="made"" up" next"#,
            r#"password="[redacted]" next"#,
        ),
        ("password='made'', up' next", "password='[redacted]' next"),
        ("password='made up''' next", "password='[redacted]' next"),
        (
            r#"{"sql":"password='made'' up'","n":1}"#,
            r#"{"sql":"password='[redacted]'","n":1}"#,
        ),
        (
            r#"{\"password\":\"made\"\" up\"}"#,
            r#"{\"password\":\"[redacted]\"}"#,
        ),
        // Two strings side by side stay two.
        (
            "password='made up' 'kept text'",
            "password='[redacted]' 'kept text'",
        ),
        (
            "password='made up', token=''",
            "password='[redacted]', token=''",
        ),
    ]);
    assert_kept(&[
        "password='' next",
        r#"{"password":"","user":"sam"}"#,
        r#"{\"password\":\"\",\"user\":\"sam\"}"#,
    ]);
}

#[test]
fn a_scheme_word_counts_only_after_the_authorization_header() {
    assert_kept(&[
        "password=Bearer next-step",
        "token = Basic setup-step",
        "api_key: bearer made-up-value",
        "X-Auth-Token: Bearer abc123def",
    ]);
    assert_table(&[
        (
            "password=Bearer-made-up-value next",
            "password=[redacted] next",
        ),
        (
            "Authorization: Bearer next-step",
            "Authorization: Bearer [redacted]",
        ),
    ]);
}

#[test]
fn no_length_turns_a_value_that_stays_into_one_that_goes() {
    let word = "a".repeat(600);
    let digits = "1".repeat(600);
    let name = "N".repeat(600);
    for kept in [
        format!("token={word}"),
        format!("password={digits}"),
        format!("password: f({word})"),
        format!("password: {word}::Secret_2"),
        format!(r#"token="${name}""#),
        format!("token=${{{name}}}"),
        format!(r#"{{"next_token":{digits},"max":2}}"#),
    ] {
        assert_kept(&[&kept]);
    }
    let original = event(json!({ "password": format!("${name}") }));
    assert!(matches!(redact_event(&original), Cow::Borrowed(_)));
}

#[test]
fn backslashes_belong_to_the_value_in_plain_and_encoded_text() {
    assert_table(&[
        (r"password=ab\ncdefghij next", "password=[redacted] next"),
        (
            r"password=made-up\temp\rest next",
            "password=[redacted] next",
        ),
        (
            r#"the 5" pipe password=ab\ncdefghij next"#,
            r#"the 5" pipe password=[redacted] next"#,
        ),
        (
            r#"{"x":"password=ab\\ncdefghij"}"#,
            r#"{"x":"password=[redacted]"}"#,
        ),
        (
            r#"{"x":"password=abc12345\nnext()"}"#,
            r#"{"x":"password=[redacted]"}"#,
        ),
        (
            r#"["password=abc12345\tnext()"]"#,
            r#"["password=[redacted]"]"#,
        ),
        (
            r#"{\"x\":\"password=abc12345\\nnext()\"}"#,
            r#"{\"x\":\"password=[redacted]\"}"#,
        ),
        (
            r#"{"x":"run\npassword=abc12345\nnext()"}"#,
            r#"{"x":"run\npassword=[redacted]"}"#,
        ),
    ]);
}

#[test]
fn backslashes_beside_a_name_do_not_change_value_boundaries() {
    assert_table(&[
        (
            r"C:\work\reset_password=ab\ncdefghij next",
            r"C:\work\reset_password=[redacted] next",
        ),
        (
            r"C:\work\temp_token=abcdefgh\tijklmnop next",
            r"C:\work\temp_token=[redacted] next",
        ),
        (r"dir\new_secret=ab\rcdefghij", r"dir\new_secret=[redacted]"),
        (r"\npassword=ab\ncdefghij", r"\npassword=[redacted]"),
        (r#"password\"=ab\ncdefghij"#, r#"password\"=[redacted]"#),
        (
            r#"say \"password\"=ab\ncdefghij"#,
            r#"say \"password\"=[redacted]"#,
        ),
        (
            r#"{"x":"C:\\work\nreset_password=abc12345\nnext()"}"#,
            r#"{"x":"C:\\work\nreset_password=[redacted]"}"#,
        ),
        (
            r#"{\"password\": abc12345\nnext()}"#,
            r#"{\"password\": [redacted]"#,
        ),
    ]);
}

#[test]
fn a_trailing_backslash_counts_and_goes_with_the_value() {
    assert_table(&[
        // Eight characters with it, seven without.
        (r"password=abcdefg\", "password=[redacted]"),
        (r"password=abcdefg\ next", "password=[redacted] next"),
        (r"password=abcdefg\, next", "password=[redacted] next"),
        (r"password=abcdefg\\", "password=[redacted]"),
        (r"password=made-up-value\", "password=[redacted]"),
        (r#"password=abcdefg\""#, r#"password=[redacted]\""#),
        (r"'password=abcdefg\'", "'password=[redacted]\\'"),
        (
            r#"say "password=abcdefg\\" now"#,
            r#"say "password=[redacted]\\" now"#,
        ),
        // A quote can keep its immediately preceding run of backslashes.
        (
            r#"{"x":"password=abcdefg\\"}"#,
            r#"{"x":"password=[redacted]\\"}"#,
        ),
        (
            r#"{"x":"password=abcdefg\\\nnext()"}"#,
            r#"{"x":"password=[redacted]"}"#,
        ),
        (
            r#"{\"x\":\"password=abcdefg\\\\\"}"#,
            r#"{\"x\":\"password=[redacted]\\\\\"}"#,
        ),
        (
            r#"{\"x\":\"password=abcdefg\\\\\\nnext()\"}"#,
            r#"{\"x\":\"password=[redacted]\"}"#,
        ),
        (
            r#"{"x":"password=abc12345\""}"#,
            r#"{"x":"password=[redacted]\""}"#,
        ),
        (
            r#"{"x":"password=abc12345\\\" z"}"#,
            r#"{"x":"password=[redacted]\\\" z"}"#,
        ),
    ]);
    // Seven characters with it.
    assert_kept(&[r"password=abcdef\", r#"{"x":"password=abcde\\"}"#]);
}

/// A name that stands inside program text is still judged by where its own value
/// ends, which may be before what made the longer value program text.
#[test]
fn a_name_inside_program_text_is_judged_by_its_own_value() {
    assert_table(&[
        (
            r#"token=a1,"password:abcdefgh1",f(x)"#,
            r#"token=a1,"password:[redacted]",f(x)"#,
        ),
        (
            r#"token=a1,\"password\":abcdefgh1\nf(x)"#,
            r#"token=a1,\"password\":[redacted]"#,
        ),
        (
            "token=a1,x>,password=abc12345",
            "token=a1,x>,password=[redacted]",
        ),
        ("token=a1,password=abc12345)", "token=[redacted]"),
    ]);
}

#[test]
fn a_quote_that_closes_a_string_opens_no_value() {
    assert_kept(&[
        r#"print("Enter password: ", end="")"#,
        r#"x = "token: " + t"#,
        r#"println!("secret: ");"#,
        "say(\"password:\")\nsay(\"next\")",
        r#"grep -rn 'token="' src && echo "done""#,
        r#"{\"text\":\"the \\\"password: \\\" prompt\"}"#,
    ]);
    // Any other character opens a value, which may be more than was meant.
    assert_table(&[(r#""password: ".to_string()"#, r#""password: "[redacted]"#)]);
}

/// Nothing before a quote decides what it is, so a string that was closed
/// earlier on the line changes nothing.
#[test]
fn a_quote_is_judged_without_what_stands_before_it() {
    let line = r#"say "password=" token=abc12345 password=""#;
    let masked = r#"say "password=" token=[redacted] password=""#;
    // The accepted limit: a blank stands behind the last quote.
    assert_table(&[(
        &format!(r#"{line} leading space""#),
        &format!(r#"{masked} leading space""#),
    )]);
    for value in ["leading space", "1 leading space", "<leading space"] {
        assert_table(&[(
            &format!(r#"{line}{value}""#),
            &format!(r#"{masked}[redacted]""#),
        )]);
    }
}

#[test]
fn in_plain_text_only_white_space_or_a_closing_mark_leaves_a_quote_without_a_value() {
    let unicode_space = "\u{2003}";
    for first in [
        " ",
        "\t",
        "\n",
        unicode_space,
        ",",
        ";",
        ")",
        "]",
        "}",
        ">",
        "\"",
        "'",
    ] {
        assert_kept(&[
            &format!(r#"password="{first}made up""#),
            &format!("password: '{first}made up'"),
        ]);
    }
    assert_kept(&[
        r#"say "password=""#,
        "say 'password: '",
        r#"tool --password " made up""#,
        r#"echo "it's" && password=" made up""#,
    ]);
    for first in [
        "(", "[", "{", "<", ".", ":", "!", "?", "=", "-", "+", "*", "/", "|", "&", "#", "%", "@",
        "^", "~", "`", "$", "_", "\\",
    ] {
        assert_table(&[(
            &format!(r#"password="{first}made up" next"#),
            r#"password="[redacted]" next"#,
        )]);
    }
}

#[test]
fn a_quoted_value_after_a_quoted_name_can_start_with_any_character() {
    for first in [" ", ",", ";", ")", "]", "}", ">", "'", "(", "."] {
        assert_table(&[
            (
                &format!(r#"{{"password": "{first}made up"}}"#),
                r#"{"password": "[redacted]"}"#,
            ),
            (
                &format!(r#"{{\"password\":\"{first}made up\"}}"#),
                r#"{\"password\":\"[redacted]\"}"#,
            ),
        ]);
    }
    assert_table(&[
        (
            r#"{"password": "\"made up"}"#,
            r#"{"password": "[redacted]"}"#,
        ),
        (
            r#"body = '{"password": "' + pw + '"}'"#,
            r#"body = '{"password": "[redacted]"}'"#,
        ),
        // Not JSON, and masked all the same.
        (
            r#"find("\"token\":") or "other""#,
            r#"find("\"token\":"[redacted]"other""#,
        ),
    ]);
}

/// A quote that was read as an opening one may take a later name with it. That
/// name's own value still goes.
#[test]
fn a_name_at_the_end_of_a_quoted_value_still_has_its_own_value_replaced() {
    let masked = r#""password: "[redacted]"[redacted]""#;
    assert_table(&[
        (r#""password: ".into(); token="made up""#, masked),
        (r#""password: ".into(); token = "made up""#, masked),
        (r#""password: ".into(); run --token "made up""#, masked),
        // The letter before the next quote belongs to that value.
        (r#""password: ".into(); token=f"made up""#, masked),
        (
            r#"find("\"token\":") or password="made up""#,
            r#"find("\"token\":"[redacted]"[redacted]""#,
        ),
    ]);
}

#[test]
fn an_authorization_scheme_followed_by_space_still_introduces_a_quoted_value() {
    let masked = r#""password: "[redacted]"[redacted]""#;
    assert_table(&[
        (
            r#""password: ".into(); Authorization: Bearer "abc12345""#,
            masked,
        ),
        (
            r#""password: ".into(); --authorization basic "12345abc""#,
            masked,
        ),
        (
            r#"\"password: \".into(); Authorization: Bearer \"abc12345\""#,
            r#"\"password: \"[redacted]\"[redacted]\""#,
        ),
    ]);
}

#[test]
fn an_exception_is_judged_on_the_whole_value() {
    assert_table(&[
        (
            r#"{"password":1,made-up-value"#,
            r#"{"password":[redacted]"#,
        ),
        (
            r#"{"password":true,ab\cdefgh next"#,
            r#"{"password":[redacted] next"#,
        ),
        (r#"{"password":null}made\up"#, r#"{"password":[redacted]"#),
    ]);
    assert_kept(&[
        // Its trailing marks and the backslashes of a quote are not part of it.
        r#"{"password":true}]"#,
        r#"[{"secret":null},{"token":false}]"#,
        r#"{\"next_token\":15000000,\"max\":2}"#,
        r#"{\"next_token\":15000000}"#,
        r#"{\"password\":null}"#,
        "token=$SERVICE_TOKEN; run",
        r#"say \"password=$SERVICE_TOKEN\" now"#,
    ]);
}

#[test]
fn a_structured_value_is_redacted_by_its_name_and_keeps_its_shape() {
    let original = event(json!({
        "api_key": "abc123",
        "max_tokens": 4096,
        "token": null,
        "password": "$PASSWORD",
        "nested": {"Password": "made up", "note": "TOKEN=abc123def"},
        "Authorization": "Bearer abc123",
        "list": ["--token abc123def", 7, {"client_secret": "x"}],
        "after": "kept",
    }));
    let redacted = redact_event(&original);
    let expected = json!({
        "api_key": "[redacted]",
        "max_tokens": 4096,
        "token": null,
        "password": "$PASSWORD",
        "nested": {"Password": "[redacted]", "note": "TOKEN=[redacted]"},
        "Authorization": "Bearer [redacted]",
        "list": ["--token [redacted]", 7, {"client_secret": "[redacted]"}],
        "after": "kept",
    });
    // As bytes, so that the order of the keys is compared too.
    let line = serde_json::to_string(&*redacted).unwrap();
    assert_eq!(line, serde_json::to_string(&event(expected)).unwrap());
    assert_eq!(serde_json::from_str::<RunEvent>(&line).unwrap(), *redacted);
    assert!(matches!(redact_event(&redacted), Cow::Borrowed(_)));
}

#[test]
fn serialized_json_inside_the_data_string_stays_valid_json() {
    let inner = json!({
        "command": "export API_KEY=\"abc123\" && run --token abc123def",
        "headers": {"authorization": "Bearer abc123"},
        "env": {"DB_PASSWORD": "a \"b\" \\ c", "max_tokens": 9},
        "file": format!("{}\nTUFERVVQ\n{}\n", pem_line("BEGIN", "PRIVATE KEY"), pem_line("END", "PRIVATE KEY")),
    });
    for level in 1..=3 {
        let mut text = inner.to_string();
        for _ in 1..level {
            text = json!({ "text": text }).to_string();
        }
        let mut got = stored(&text);
        for secret in ["abc123", "TUFERVVQ", r#"b\"#] {
            assert!(!got.contains(secret), "level {level}: {secret} in {got}");
        }
        for _ in 1..level {
            let outer: Value = serde_json::from_str(&got).unwrap();
            got = outer["text"].as_str().unwrap().to_owned();
        }
        let parsed: Value = serde_json::from_str(&got)
            .unwrap_or_else(|error| panic!("level {level}: {error}: {got}"));
        assert_eq!(parsed["env"]["max_tokens"], 9, "level {level}");
        assert_eq!(parsed["env"]["DB_PASSWORD"], "[redacted]", "level {level}");
        assert_eq!(
            parsed["headers"]["authorization"], "Bearer [redacted]",
            "level {level}"
        );
    }
}

#[test]
fn an_event_without_a_secret_is_not_copied() {
    let original = event(json!({"text": "max_tokens: 4096 monkey=banana", "items": [1, "two"]}));
    assert!(matches!(redact_event(&original), Cow::Borrowed(_)));
}

/// One line of a few megabytes, secrets and near misses mixed. A scan that
/// started again from every name would not end within the test's time limit.
#[test]
fn a_long_line_is_redacted_from_end_to_end() {
    let unit = "TOKEN=abc123def max_tokens: 4096 api_key is missing; ";
    let line = unit.repeat(40_000);
    assert_eq!(
        stored(&line),
        line.replace("TOKEN=abc123def", "TOKEN=[redacted]")
    );

    for unit in [
        r#"token=" "#,
        r#"token="<"#,
        r#"token=\"<"#,
        r#"token=\'"#,
        "a.token:",
        "sk-",
        r#"\\\\\\\\"#,
        "token=(",
        "token=<",
        "token=x,password=\"",
        "authorization=",
        "token=Bearer(",
        "token:x(",
        "token=abc::",
        "say(\"token: \"); ",
        "token='; grep 'token=\"' ",
    ] {
        let line = unit.repeat(2_000_000 / unit.len());
        stored(&line);
    }
    // Names that stand close together before one long run of marks.
    stored(&format!("{}(", "a.token:".repeat(250_000)));
    stored(&format!(
        "{}{}",
        "a.token:".repeat(1_000),
        ")".repeat(1_000_000)
    ));
    // Nearby names share the scan for a distant program-text marker.
    for tail in ["(x", "x>y", "::"] {
        let line = format!("{}{tail}", "a.token:".repeat(250_000));
        assert_eq!(stored(&line), line, "{tail}");
    }
    let header = format!("{}\n", pem_line("BEGIN", "PRIVATE KEY"));
    let line = header.repeat(50_000);
    assert_eq!(
        stored(&line),
        format!("{}[redacted]", pem_line("BEGIN", "PRIVATE KEY"))
    );
    let line = format!("{} ", pem_line("BEGIN", "PRIVATE KEY")).repeat(60_000);
    assert_eq!(stored(&line), line);
    let tail = format!("{} TOKEN=abc123def", "x".repeat(3_000_000));
    assert!(stored(&tail).ends_with(" TOKEN=[redacted]"));
}

#[test]
fn unquoted_masking_uses_literal_boundaries() {
    assert_table(&[
        (
            r#"note: "status password=ab\nmade-up-tail" next"#,
            r#"note: "status password=[redacted]" next"#,
        ),
        (
            r#"{\"note\":\"status password=ab\nmade-up-tail\"}"#,
            r#"{\"note\":\"status password=[redacted]\"}"#,
        ),
        (
            r#"say \"password=ab12345\" now"#,
            r#"say \"password=[redacted]\" now"#,
        ),
        (
            r#"password=ab12345\" next"#,
            r#"password=[redacted]\" next"#,
        ),
        (r"password=ab12345\ next", "password=[redacted] next"),
        (r"password=ab12345\nnext()", "password=[redacted]"),
        (r"password=ab\ncdefghij", "password=[redacted]"),
        (r"password=std::read\path", "password=[redacted]"),
        (r"password=run_next\", "password=[redacted]"),
        (
            "password=made-up-value\u{2003}next",
            "password=[redacted]\u{2003}next",
        ),
    ]);
}
