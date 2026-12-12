//! Resolve terminal callback data exclusively from transaction-frozen evidence.
use std::collections::{BTreeMap, BTreeSet};

use orch8_types::{
    error::StorageError,
    terminal::{TerminalExternalizedPayload, TerminalSnapshot},
};
use serde_json::Value;

/// Match the terminal template view: the last output for a block wins.
/// Older attempt references are not needed to dispatch this terminal generation.
pub fn retain_latest_outputs(snapshot: &mut TerminalSnapshot) {
    let mut outputs = BTreeMap::new();
    for output in std::mem::take(&mut snapshot.outputs) {
        if matches!(
            output.output_ref.as_deref(),
            Some("__in_progress__" | "__retry__")
        ) || output.block_id.as_str().starts_with("_interceptor:")
            || output.block_id.as_str().starts_with("_sla:")
        {
            continue;
        }
        outputs.insert(output.block_id.clone(), output);
    }
    snapshot.outputs = outputs.into_values().collect();
}

/// References used by the frozen context and the selected output view.
pub fn referenced_keys(snapshot: &TerminalSnapshot) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    crate::externalizing::visit_context_refs(&snapshot.instance.context.data, |key, _| {
        keys.insert(key.to_owned());
    });
    keys.extend(snapshot.outputs.iter().filter_map(|output| {
        output
            .output_ref
            .as_deref()
            .filter(|key| *key != "__error__")
            .map(str::to_owned)
    }));
    keys
}

/// Decode the storage codec before an encryption decorator opens the payload.
pub fn decode_evidence(evidence: &TerminalExternalizedPayload) -> Result<Value, StorageError> {
    let legacy_bytes = evidence
        .payload_hex
        .as_deref()
        .map(|hex| {
            if hex.len() % 2 != 0 || hex.len() > crate::compression::MAX_PAYLOAD_BYTES * 4 {
                return Err(StorageError::Query(
                    "invalid frozen terminal payload bytes".into(),
                ));
            }
            hex.as_bytes()
                .chunks_exact(2)
                .map(|pair| {
                    let pair = std::str::from_utf8(pair).map_err(|_| {
                        StorageError::Query("invalid frozen terminal payload bytes".into())
                    })?;
                    u8::from_str_radix(pair, 16).map_err(|_| {
                        StorageError::Query("invalid frozen terminal payload bytes".into())
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;
    crate::externalizing::decode_payload(
        Some(evidence.payload.clone()),
        evidence.payload_bytes.clone().or(legacy_bytes),
        evidence.compression.as_deref(),
    )
}

/// Open references without consulting mutable storage. Old snapshots that lack
/// required evidence fail explicitly; current live values cannot repair them.
pub fn hydrate_snapshot(snapshot: &mut TerminalSnapshot) -> Result<(), StorageError> {
    retain_latest_outputs(snapshot);
    let required = referenced_keys(snapshot);
    let mut values = BTreeMap::new();
    for evidence in &snapshot.externalized {
        if required.contains(&evidence.ref_key) {
            let value = decode_evidence(evidence)?;
            if crate::encrypting::is_vault_reference(&value) {
                return Err(StorageError::Query(
                    "terminal frozen payload requires its external vault".into(),
                ));
            }
            values.insert(evidence.ref_key.clone(), value);
        }
    }
    if required.iter().any(|key| !values.contains_key(key)) {
        return Err(StorageError::Query(
            "terminal snapshot is missing frozen externalized evidence".into(),
        ));
    }
    crate::externalizing::replace_context_refs(
        &mut snapshot.instance.context.data,
        |key, versioned| {
            values.get(key).cloned().map(|mut payload| {
                if !versioned {
                    crate::externalizing::escape_literals(&mut payload);
                }
                payload
            })
        },
    );
    crate::externalizing::unescape_literals(&mut snapshot.instance.context.data);
    for output in &mut snapshot.outputs {
        if output.output_ref.as_deref() == Some("__error__") {
            continue;
        }
        if let Some(reference) = output.output_ref.take() {
            output.output = values
                .get(&reference)
                .cloned()
                .ok_or_else(|| StorageError::Query("terminal output evidence is missing".into()))?;
        }
    }
    Ok(())
}
