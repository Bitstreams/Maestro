//! BOLT 2 channel-identifier derivation.
//!
//! Lightning's cross-implementation channel identifier (per BOLT 2 §2.2, where the spec calls it `channel_id`)
//! is the funding transaction identifier in internal byte order with its last two bytes XORed with the funding
//! `output_index` (big-endian `u16`). CLN uses this directly everywhere; LND's native shape is the funding
//! outpoint (`channel_point` = `"{transaction_identifier}:{output_index}"`), so we derive the channel
//! identifier from it when surfacing channels into the cross-backend layer.
//!
//! Private to this crate: only the LND adapter needs the derivation. Other backends whose native shape is
//! already the BOLT 2 channel identifier (CLN) don't have to translate anything.

use thiserror::Error;

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum Bolt2Error {
    #[error("channel_point missing `:` separator: {0:?}")]
    MissingSeparator(String),
    #[error("channel_point output_index not a u32: {0:?}")]
    BadOutputIndex(String),
    #[error("channel_point funding transaction_identifier not 32-byte hex: {0:?}")]
    BadTransactionIdentifier(String),
}

/// Derive the BOLT 2 channel identifier (64-char lowercase hex) from LND's `channel_point` string
/// (`"{funding_transaction_identifier_be_hex}:{output_index}"`).
pub(crate) fn channel_identifier_from_channel_point(channel_point: &str) -> Result<String, Bolt2Error> {
    let (transaction_identifier_hex, output_index_str) =
        channel_point.split_once(':').ok_or_else(|| Bolt2Error::MissingSeparator(channel_point.to_string()))?;
    let output_index: u32 =
        output_index_str.parse().map_err(|_| Bolt2Error::BadOutputIndex(output_index_str.to_string()))?;

    let mut transaction_identifier_bytes = hex::decode(transaction_identifier_hex)
        .map_err(|_| Bolt2Error::BadTransactionIdentifier(transaction_identifier_hex.to_string()))?;
    if transaction_identifier_bytes.len() != 32 {
        return Err(Bolt2Error::BadTransactionIdentifier(transaction_identifier_hex.to_string()));
    }
    // Display form is big-endian; internal storage (and what BOLT 2 XORs against) is little-endian.
    transaction_identifier_bytes.reverse();
    transaction_identifier_bytes[30] ^= ((output_index >> 8) & 0xff) as u8;
    transaction_identifier_bytes[31] ^= (output_index & 0xff) as u8;
    Ok(hex::encode(transaction_identifier_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_index_zero_yields_reversed_transaction_identifier() {
        assert_eq!(
            channel_identifier_from_channel_point("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20:0")
                .unwrap(),
            "201f1e1d1c1b1a191817161514131211100f0e0d0c0b0a090807060504030201",
        );
    }

    #[test]
    fn output_index_xors_last_two_bytes_big_endian() {
        // 4660 == 0x1234
        assert_eq!(
            channel_identifier_from_channel_point(
                "0000000000000000000000000000000000000000000000000000000000000000:4660"
            )
            .unwrap(),
            "0000000000000000000000000000000000000000000000000000000000001234",
        );
    }

    #[test]
    fn output_index_one_sets_only_low_byte() {
        assert_eq!(
            channel_identifier_from_channel_point("0000000000000000000000000000000000000000000000000000000000000000:1")
                .unwrap(),
            "0000000000000000000000000000000000000000000000000000000000000001",
        );
    }

    #[test]
    fn output_index_xor_preserves_other_bytes() {
        // Display form all 0xaa with low-bytes 0xff 0xff; XOR last two with 0x0001 → 0xaa 0xab.
        assert_eq!(
            channel_identifier_from_channel_point("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaffff:1")
                .unwrap(),
            "ffffaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab",
        );
    }

    #[test]
    fn rejects_missing_separator() {
        assert!(matches!(channel_identifier_from_channel_point("abc"), Err(Bolt2Error::MissingSeparator(_))));
    }

    #[test]
    fn rejects_non_numeric_output_index() {
        assert!(matches!(
            channel_identifier_from_channel_point("0000000000000000000000000000000000000000000000000000000000000000:x"),
            Err(Bolt2Error::BadOutputIndex(_))
        ));
    }

    #[test]
    fn rejects_short_transaction_identifier() {
        assert!(matches!(
            channel_identifier_from_channel_point("dead:0"),
            Err(Bolt2Error::BadTransactionIdentifier(_))
        ));
    }

    #[test]
    fn rejects_non_hex_transaction_identifier() {
        assert!(matches!(
            channel_identifier_from_channel_point("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz:0"),
            Err(Bolt2Error::BadTransactionIdentifier(_))
        ));
    }
}
