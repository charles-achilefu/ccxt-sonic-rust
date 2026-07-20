//! Canonical JSON types and explicit compatibility boundaries.

use crate::error::{Error, ParseError, Result};

/// Canonical JSON DOM for REST and WebSocket ingress and internal parsing.
pub type JsonValue = sonic_rs::Value;

/// Legacy/public JSON DOM used only at explicit compatibility boundaries.
pub type LegacyJsonValue = serde_json::Value;

/// Parses untrusted network JSON into the canonical Sonic DOM.
#[inline]
pub fn from_slice(bytes: &[u8]) -> Result<JsonValue> {
    sonic_rs::from_slice(bytes)
        .map_err(|error| ParseError::sonic_json(&error))
        .map_err(Error::from)
}

/// Converts the canonical Sonic DOM to the public/legacy Serde JSON DOM.
///
/// This walks and allocates a second tree. Call it only at an explicit public
/// or compatibility boundary, after venue normalization.
#[inline]
pub fn to_legacy(value: &JsonValue) -> Result<LegacyJsonValue> {
    serde_json::to_value(value)
        .map_err(ParseError::from)
        .map_err(Error::from)
}

/// Converts only an optional final raw-info subdocument.
#[inline]
pub fn optional_to_legacy(value: Option<&JsonValue>) -> Result<Option<LegacyJsonValue>> {
    value.map(to_legacy).transpose()
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use sonic_rs::JsonValueTrait;

    #[test]
    fn parses_native_and_converts_only_at_boundary() {
        let native = from_slice(br#"{"price":"100.25","n":3,"ok":true}"#).unwrap();
        assert_eq!(native["price"].as_str(), Some("100.25"));

        let legacy = to_legacy(&native).unwrap();
        assert_eq!(
            legacy,
            serde_json::json!({"price": "100.25", "n": 3, "ok": true})
        );
    }

    #[test]
    fn supports_json_shapes_unicode_and_numeric_edges() {
        let native = from_slice(
            br#"{"array":[null,true,"caf\u00e9"],"min":-9223372036854775808,"max":9223372036854775807,"umax":18446744073709551615,"large":1e300,"small":1e-300,"negative_zero":-0.0}"#,
        )
        .unwrap();

        assert!(native["array"][0].is_null());
        assert_eq!(native["array"][1].as_bool(), Some(true));
        assert_eq!(native["array"][2].as_str(), Some("café"));
        assert_eq!(native["min"].as_i64(), Some(i64::MIN));
        assert_eq!(native["max"].as_i64(), Some(i64::MAX));
        assert_eq!(native["umax"].as_u64(), Some(u64::MAX));
        assert!(native["large"].as_f64().is_some_and(f64::is_finite));
        assert!(native["small"].as_f64().is_some_and(|value| value > 0.0));
        // Sonic canonicalizes JSON negative zero to numeric zero in its DOM.
        assert_eq!(native["negative_zero"].as_f64(), Some(0.0));
    }

    #[test]
    fn rejects_invalid_utf8_and_trailing_content() {
        assert!(from_slice(&[b'"', 0xff, b'"']).is_err());
        assert!(from_slice(br#"{"ok":true} trailing"#).is_err());
    }

    #[test]
    fn duplicate_keys_follow_sonic_semantics_at_legacy_boundary() {
        let native = from_slice(br#"{"value":1,"value":2}"#).unwrap();
        let legacy = to_legacy(&native).unwrap();

        assert_eq!(legacy["value"], 2);
    }
}
