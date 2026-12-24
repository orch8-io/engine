use serde::{Deserialize, Serialize};
use std::fmt;
use zeroize::Zeroize;

/// A wrapper for sensitive strings that redacts the value in Debug and Serialize output.
/// Use `.expose()` to access the inner value when you actually need it.
///
/// Deserialization rejects the [`REDACTED_PLACEHOLDER`] literal: a
/// read→serialize→deserialize→persist cycle (echo-back update, config
/// dump+reload) must fail loudly rather than silently adopt `[REDACTED]` as
/// the live secret.
#[derive(Clone, Default)]
pub struct SecretString(String);

/// Placeholder emitted by `Debug`, `Serialize`, and `redact()` for non-empty secrets.
pub const REDACTED_PLACEHOLDER: &str = "[REDACTED]";

impl<'de> Deserialize<'de> for SecretString {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s == REDACTED_PLACEHOLDER {
            return Err(serde::de::Error::custom(
                "cannot deserialize the redaction placeholder \"[REDACTED]\" as a secret: \
                 this value was redacted on output; supply the real secret or omit the field",
            ));
        }
        Ok(Self(s))
    }
}

impl SecretString {
    #[must_use]
    pub const fn new(s: String) -> Self {
        Self(s)
    }

    /// Access the actual secret value. Call sites should keep the returned `&str`
    /// out of logs, telemetry, and serialized output — use [`Self::redact`] instead.
    #[must_use = "secret values must not be dropped silently; call .redact() for display"]
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Return a safe-to-log placeholder (`""` when empty, `[REDACTED]` otherwise).
    #[must_use]
    pub const fn redact(&self) -> &'static str {
        if self.0.is_empty() {
            ""
        } else {
            REDACTED_PLACEHOLDER
        }
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            f.write_str("SecretString(\"\")")
        } else {
            f.write_str("SecretString(\"[REDACTED]\")")
        }
    }
}

impl Serialize for SecretString {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_empty() {
            s.serialize_str("")
        } else {
            s.serialize_str(REDACTED_PLACEHOLDER)
        }
    }
}

impl From<String> for SecretString {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for SecretString {
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.redact())
    }
}

impl PartialEq for SecretString {
    /// Constant-time contents comparison for equal-length secrets.
    /// Different lengths may be rejected early by the slice comparison.
    fn eq(&self, other: &Self) -> bool {
        use subtle::ConstantTimeEq;
        self.0.as_bytes().ct_eq(other.0.as_bytes()).into()
    }
}

impl Eq for SecretString {}

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}
