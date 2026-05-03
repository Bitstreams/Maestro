use serde::de::{Deserialize, Deserializer, Error as DeError};
use thiserror::Error;

pub const RESERVED_KEYWORDS: &[&str] = &["all", "any", "none", "immediately", "on_completion"];

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IdentifierError {
    #[error("identifier must not be empty")]
    Empty,
    #[error("identifier must start with a lowercase letter or underscore, got `{0}`")]
    BadStart(char),
    #[error("identifier may only contain lowercase letters, digits, and underscores, got `{0}`")]
    BadChar(char),
    #[error("`{0}` is a reserved keyword and cannot be used as an identifier")]
    Reserved(String),
}

/// Shape: `[a-z_][a-z0-9_]*`, non-empty, not reserved.
pub fn validate_shape(s: &str) -> Result<(), IdentifierError> {
    let mut chars = s.chars();
    let first = chars.next().ok_or(IdentifierError::Empty)?;
    if !(first.is_ascii_lowercase() || first == '_') {
        return Err(IdentifierError::BadStart(first));
    }
    for c in chars {
        if !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
            return Err(IdentifierError::BadChar(c));
        }
    }
    if RESERVED_KEYWORDS.contains(&s) {
        return Err(IdentifierError::Reserved(s.to_string()));
    }
    Ok(())
}

/// `#[serde(deserialize_with = "deserialize_shape")]` to validate shape on parse.
pub fn deserialize_shape<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    validate_shape(&s).map_err(D::Error::custom)?;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_simple_lowercase() {
        assert!(validate_shape("alice").is_ok());
        assert!(validate_shape("bob").is_ok());
        assert!(validate_shape("node_1").is_ok());
        assert!(validate_shape("ch_alice_bob").is_ok());
        assert!(validate_shape("_hidden").is_ok());
        assert!(validate_shape("a").is_ok());
        assert!(validate_shape("a1").is_ok());
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(validate_shape(""), Err(IdentifierError::Empty));
    }

    #[test]
    fn rejects_bad_start() {
        assert_eq!(validate_shape("Alice"), Err(IdentifierError::BadStart('A')));
        assert_eq!(validate_shape("1node"), Err(IdentifierError::BadStart('1')));
        assert_eq!(validate_shape("-foo"), Err(IdentifierError::BadStart('-')));
    }

    #[test]
    fn rejects_bad_chars() {
        assert_eq!(validate_shape("ali-ce"), Err(IdentifierError::BadChar('-')));
        assert_eq!(validate_shape("ali ce"), Err(IdentifierError::BadChar(' ')));
        assert_eq!(validate_shape("aliCe"), Err(IdentifierError::BadChar('C')));
        assert_eq!(validate_shape("ali.ce"), Err(IdentifierError::BadChar('.')));
    }

    #[test]
    fn rejects_reserved_keywords() {
        for kw in RESERVED_KEYWORDS {
            assert_eq!(
                validate_shape(kw),
                Err(IdentifierError::Reserved((*kw).to_string())),
                "expected `{kw}` to be reserved"
            );
        }
    }

    #[test]
    fn allows_words_containing_reserved_substrings() {
        assert!(validate_shape("all_nodes").is_ok());
        assert!(validate_shape("anyone").is_ok());
        assert!(validate_shape("immediately_after").is_ok());
    }

    #[derive(serde::Deserialize, Debug)]
    struct Wrapper {
        #[serde(deserialize_with = "deserialize_shape")]
        name: String,
    }

    #[test]
    fn deserialize_shape_accepts_valid() {
        let w: Wrapper = serde_yaml::from_str("name: alice\n").unwrap();
        assert_eq!(w.name, "alice");
    }

    #[test]
    fn deserialize_shape_rejects_invalid() {
        let err = serde_yaml::from_str::<Wrapper>("name: Alice\n").unwrap_err();
        let message = err.to_string();
        assert!(message.contains("must start with"), "unexpected error: {message}");
    }

    #[test]
    fn deserialize_shape_rejects_reserved() {
        let err = serde_yaml::from_str::<Wrapper>("name: all\n").unwrap_err();
        let message = err.to_string();
        assert!(message.contains("reserved"), "unexpected error: {message}");
    }
}
