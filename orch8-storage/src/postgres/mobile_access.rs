//! The legacy mobile tenant remains explicit; catalog persistence is SQLite-only.

use crate::MobileInstanceAccess;
use orch8_types::error::StorageError;

pub(super) fn require_legacy(access: &MobileInstanceAccess) -> Result<(), StorageError> {
    match access {
        MobileInstanceAccess::Legacy => Ok(()),
        MobileInstanceAccess::Catalog { .. } => Err(StorageError::Unsupported(
            "mobile catalog persistence requires SQLite".into(),
        )),
    }
}
