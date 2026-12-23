use crate::{Fault, FaultKind};
use std::borrow::Cow;

/// Parsed `"$ENV_VAR"` or literal value (with `"$$..."` escaping a leading `$`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DollarValue<'a> {
    Literal(Cow<'a, str>),
    Env(&'a str),
}

pub fn is_valid_env_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes
        .next()
        .is_some_and(|b| b == b'_' || b.is_ascii_alphabetic())
        && bytes.all(|b| b == b'_' || b.is_ascii_alphanumeric())
}

pub fn parse_dollar_value(raw: &str) -> Result<DollarValue<'_>, Fault> {
    if let Some(escaped) = raw.strip_prefix("$$") {
        return Ok(DollarValue::Literal(Cow::Owned(format!("${escaped}"))));
    }
    if let Some(env) = raw.strip_prefix('$') {
        if is_valid_env_identifier(env) {
            return Ok(DollarValue::Env(env));
        }
        return Err(Fault::new(
            FaultKind::HostConfigInvalid,
            "invalid environment variable reference; expected $ENV_VAR",
        ));
    }
    Ok(DollarValue::Literal(Cow::Borrowed(raw)))
}

#[test]
fn dollar_values_preserve_literals_and_validate_references() {
    for (raw, expected) in [("", ""), ("a$b", "a$b"), ("$$", "$"), ("$$NAME", "$NAME")] {
        assert_eq!(
            parse_dollar_value(raw).unwrap(),
            DollarValue::Literal(expected.into())
        );
    }
    for name in ["ENV_VAR", "_name2"] {
        let raw = format!("${name}");
        assert_eq!(parse_dollar_value(&raw).unwrap(), DollarValue::Env(name));
    }
    for raw in ["$", "$2BAD", "$BAD-NAME", "$NAME ", "${NAME}", "$非"] {
        let fault = parse_dollar_value(raw).unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::HostConfigInvalid));
        assert_eq!(
            fault.message(),
            "invalid environment variable reference; expected $ENV_VAR"
        );
    }
}
