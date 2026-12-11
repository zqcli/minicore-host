use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, str::FromStr};

/// The exact 32-symbol alphabet from SPEC §2. Each generated symbol carries five
/// independent random bits; there are no type, parent, time, or device prefixes.
pub const ID_ALPHABET: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";
pub const ID_LENGTH: usize = 20;
/// Number of random alphabet symbols appended after `"d_"` in a `diagnostic_id`.
pub const DIAGNOSTIC_ID_LENGTH: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidId;
impl fmt::Display for InvalidId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ID must contain exactly 20 lowercase characters from the MiniCore alphabet")
    }
}
impl std::error::Error for InvalidId {}

#[derive(Debug)]
pub struct IdGenerationError(getrandom::Error);
impl fmt::Display for IdGenerationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "system secure random source failed: {}", self.0)
    }
}
impl std::error::Error for IdGenerationError {}

/// Thin local ID generation. Failure is returned; no timestamps, weak RNG, or
/// synthetic fallback is used. Masking is unbiased because 32 divides 256.
pub fn new_id() -> Result<String, IdGenerationError> {
    let mut random = [0_u8; ID_LENGTH];
    getrandom::fill(&mut random).map_err(IdGenerationError)?;
    Ok(encode_random(random))
}

/// Generates a short fault correlation identifier (`d_` + 8 unbiased random
/// symbols from [`ID_ALPHABET`], 40 bits of entropy) for `Fault.diagnostic_id`
/// and `LogRecord.diagnostic_id`.
pub fn new_diagnostic_id() -> Result<String, IdGenerationError> {
    let mut random = [0_u8; DIAGNOSTIC_ID_LENGTH];
    getrandom::fill(&mut random).map_err(IdGenerationError)?;
    let mut out = String::with_capacity(2 + DIAGNOSTIC_ID_LENGTH);
    out.push_str("d_");
    for byte in random {
        out.push(char::from(ID_ALPHABET[usize::from(byte & 31)]));
    }
    Ok(out)
}

fn encode_random(random: [u8; ID_LENGTH]) -> String {
    random
        .into_iter()
        .map(|byte| char::from(ID_ALPHABET[usize::from(byte & 31)]))
        .collect()
}

fn validate_id(value: &str) -> Result<(), InvalidId> {
    if value.len() == ID_LENGTH && value.bytes().all(|byte| ID_ALPHABET.contains(&byte)) {
        Ok(())
    } else {
        Err(InvalidId)
    }
}

macro_rules! ids {
    ($($name:ident),+ $(,)?) => {$ (
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(String);
        impl $name {
            pub fn new() -> Result<Self, IdGenerationError> { new_id().map(Self) }
            pub fn as_str(&self) -> &str { &self.0 }
        }
        impl FromStr for $name {
            type Err = InvalidId;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                validate_id(value)?;
                Ok(Self(value.to_owned()))
            }
        }
        impl TryFrom<String> for $name {
            type Error = InvalidId;
            fn try_from(value: String) -> Result<Self, Self::Error> {
                validate_id(&value)?;
                Ok(Self(value))
            }
        }
        impl AsRef<str> for $name { fn as_ref(&self) -> &str { self.as_str() } }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.fmt(f) }
        }
        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> { s.serialize_str(&self.0) }
        }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                String::deserialize(d)?.try_into().map_err(serde::de::Error::custom)
            }
        }
    )+};
}
ids!(
    HostId,
    HostIncarnation,
    AgentId,
    SessionId,
    TurnId,
    LoadId,
    MessageId,
    OperationId,
    SubscriptionId,
    InteractionId
);

/// Upstream ToolCall identifiers are preserved verbatim within the printable
/// ASCII wire contract (`1..=256` bytes, `0x21..=0x7e` excluding `"` and `\`).
/// Locate them together with their `TurnId`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolCallIdError {
    InvalidLength,
    NonPrintable,
}
impl fmt::Display for ToolCallIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength => f.write_str("tool call ID must be 1..=256 bytes"),
            Self::NonPrintable => f.write_str("tool call ID must contain printable ASCII text"),
        }
    }
}
impl std::error::Error for ToolCallIdError {}
impl From<ToolCallIdError> for crate::ValidationError {
    fn from(error: ToolCallIdError) -> Self {
        Self(error.to_string())
    }
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ToolCallId(Box<str>);
impl ToolCallId {
    pub fn new(value: impl AsRef<str>) -> Result<Self, ToolCallIdError> {
        let value = value.as_ref();
        Self::validate(value)?;
        Ok(Self(value.into()))
    }
    fn validate(value: &str) -> Result<(), ToolCallIdError> {
        if value.is_empty() || value.len() > 256 {
            return Err(ToolCallIdError::InvalidLength);
        }
        if !value
            .bytes()
            .all(|byte| (0x21..=0x7e).contains(&byte) && byte != b'"' && byte != b'\\')
        {
            return Err(ToolCallIdError::NonPrintable);
        }
        Ok(())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl FromStr for ToolCallId {
    type Err = ToolCallIdError;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}
impl TryFrom<String> for ToolCallId {
    type Error = ToolCallIdError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::validate(&value)?;
        Ok(Self(value.into_boxed_str()))
    }
}
impl TryFrom<&str> for ToolCallId {
    type Error = ToolCallIdError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}
impl AsRef<str> for ToolCallId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}
impl fmt::Display for ToolCallId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl fmt::Debug for ToolCallId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl Serialize for ToolCallId {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.0)
    }
}
impl<'de> Deserialize<'de> for ToolCallId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .try_into()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_symbol_has_exactly_eight_byte_preimages() {
        let mut counts = [0; 32];
        for byte in 0..=255_u8 {
            let encoded = encode_random([byte; ID_LENGTH]);
            let index = ID_ALPHABET
                .iter()
                .position(|c| *c == encoded.as_bytes()[0])
                .unwrap();
            counts[index] += 1;
        }
        assert_eq!(counts, [8; 32]);
    }

    #[test]
    fn diagnostic_id_uses_prefix_and_canonical_alphabet() {
        let first = new_diagnostic_id().expect("diagnostic id");
        let second = new_diagnostic_id().expect("diagnostic id");
        assert_eq!(first.len(), 2 + DIAGNOSTIC_ID_LENGTH);
        assert!(first.starts_with("d_"));
        assert!(first[2..].bytes().all(|byte| ID_ALPHABET.contains(&byte)));
        assert_ne!(first, second);
    }
}
