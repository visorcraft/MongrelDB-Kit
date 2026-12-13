//! Native typed columnar and row-oriented batch ingestion for MongrelDB Kit.
//!
//! Converts columnar or row batches straight into engine-native `CoreValue`
//! cells (bypassing per-row JSON serialization and per-row return materialization)
//! and commits them in a single coordinated durable transaction bound to the
//! live `(table_id, schema_id)` generation. Tables that use Kit-only guard tables
//! (unique constraints, foreign keys, composite primary keys, generated columns,
//! or Kit-resolved defaults) fall back automatically to a single transactional
//! `insert_many` after validating authorization up front.

use crate::db::Database;
use crate::error::{KitError, Result};
use crate::schema::json_to_core;
use mongreldb_core::auth::Permission;
use mongreldb_core::memtable::Value as CoreValue;
use mongreldb_core::{encode_sparse_text_v1, sparse_terms_from_text_v1};
use mongreldb_kit_core::schema::{
    Column, ColumnType, DefaultKind, EmbeddingSource, Table as KitTable,
};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

/// Typed columnar payload for [`Database::bulk_load_columns`].
#[derive(Debug, Clone)]
pub enum BulkColumn {
    Int64(Vec<Option<i64>>),
    Float64(Vec<Option<f64>>),
    Bool(Vec<Option<bool>>),
    Text(Vec<Option<String>>),
    Bytes(Vec<Option<Vec<u8>>>),
    Embedding(Vec<Option<Vec<f32>>>),
    SparseTerms(Vec<Option<Vec<(u32, f32)>>>),
    /// Derive a `Sparse` (or `Bytes`) column from a `Text` or `Bytes` column
    /// in the same batch via [`encode_sparse_text_v1`].
    SparseFromText {
        source_column: String,
        vocab_mod: u32,
    },
    /// Generic JSON values for remaining Kit types (`Json`, `Date`, `Uuid`, etc.).
    Json(Vec<Value>),
}

impl BulkColumn {
    fn row_len(&self) -> Option<usize> {
        match self {
            Self::Int64(v) => Some(v.len()),
            Self::Float64(v) => Some(v.len()),
            Self::Bool(v) => Some(v.len()),
            Self::Text(v) => Some(v.len()),
            Self::Bytes(v) => Some(v.len()),
            Self::Embedding(v) => Some(v.len()),
            Self::SparseTerms(v) => Some(v.len()),
            Self::SparseFromText { .. } => None,
            Self::Json(v) => Some(v.len()),
        }
    }

    fn contains_null(&self) -> bool {
        match self {
            Self::Int64(v) => v.iter().any(Option::is_none),
            Self::Float64(v) => v.iter().any(Option::is_none),
            Self::Bool(v) => v.iter().any(Option::is_none),
            Self::Text(v) => v.iter().any(Option::is_none),
            Self::Bytes(v) => v.iter().any(Option::is_none),
            Self::Embedding(v) => v.iter().any(Option::is_none),
            Self::SparseTerms(v) => v.iter().any(Option::is_none),
            Self::SparseFromText { .. } => false,
            Self::Json(v) => v.iter().any(Value::is_null),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum PkKey {
    Int(i64),
    Bytes(Vec<u8>),
    Bool(bool),
    FloatBits(u64),
}

fn core_value_to_pk_key(val: &CoreValue) -> Option<PkKey> {
    match val {
        CoreValue::Int64(i) => Some(PkKey::Int(*i)),
        CoreValue::Bytes(b) => Some(PkKey::Bytes(b.clone())),
        CoreValue::Bool(b) => Some(PkKey::Bool(*b)),
        CoreValue::Float64(f) => Some(PkKey::FloatBits(f.to_bits())),
        _ => None,
    }
}

fn is_fast_path_storage_type(ty: ColumnType) -> bool {
    matches!(
        ty,
        ColumnType::Bool
            | ColumnType::Int8
            | ColumnType::Int16
            | ColumnType::Int32
            | ColumnType::Int64
            | ColumnType::TimestampNanos
            | ColumnType::Float32
            | ColumnType::Float64
            | ColumnType::Text
            | ColumnType::Bytes
            | ColumnType::Json
            | ColumnType::Date
            | ColumnType::DateTime
            | ColumnType::Embedding
            | ColumnType::Sparse
    )
}

fn can_use_core_fast_path(table: &KitTable, columns: &HashMap<String, BulkColumn>) -> bool {
    if !table.unique_constraints.is_empty()
        || !table.foreign_keys.is_empty()
        || table.primary_key.len() > 1
    {
        return false;
    }
    // If a single-column PK is omitted (e.g. static/Now/Uuid default), route
    // through Kit's transactional path so defaults and duplicate-PK checks apply.
    if table.primary_key.len() == 1 && !columns.contains_key(&table.primary_key[0]) {
        return false;
    }
    for col in &table.columns {
        if col.generated {
            return false;
        }
        if matches!(
            col.default,
            Some(DefaultKind::Sequence(_) | DefaultKind::CustomName(_))
        ) {
            return false;
        }
        if let Some(col_data) = columns.get(&col.name) {
            if !is_fast_path_storage_type(col.storage_type) {
                return false;
            }
            // Explicit null on a defaulted column is replaced by Kit defaults
            // in `insert_many`; delegate to fallback so semantics match.
            if col.default.is_some() && col_data.contains_null() {
                return false;
            }
            // If SparseFromText reads from a column that contains nulls (and
            // either the source or target has a default), route through fallback
            // so source/target defaults resolve consistently before derivation.
            if let BulkColumn::SparseFromText { source_column, .. } = col_data {
                let source_has_null = columns
                    .get(source_column)
                    .is_some_and(BulkColumn::contains_null);
                let source_has_default = table
                    .column(source_column)
                    .is_some_and(|c| c.default.is_some());
                if source_has_null && (col.default.is_some() || source_has_default) {
                    return false;
                }
            }
        } else if let Some(def) = &col.default {
            // Date `Now` defaults produce date-only strings in Kit (`YYYY-MM-DD`),
            // Text `Uuid` defaults produce UTF-8 UUID strings in Kit (whereas the
            // engine generates native `CoreValue::Uuid` which mismatches `TypeId::Bytes`),
            // and omitted defaults on columns with Kit numeric/length bounds must
            // pass Kit validation.
            if let DefaultKind::Static(v) = def {
                if json_to_core(v, col.storage_type).is_err() {
                    return false;
                }
            }
            if (col.storage_type == ColumnType::Date && matches!(def, DefaultKind::Now))
                || (col.storage_type == ColumnType::Text && matches!(def, DefaultKind::Uuid))
            {
                return false;
            }
            if col.min.is_some()
                || col.max.is_some()
                || col.min_length.is_some()
                || col.max_length.is_some()
            {
                return false;
            }
        }
    }
    true
}

fn validate_int_bounds(table: &KitTable, col: &Column, v: i64) -> Result<()> {
    let ok = match col.storage_type {
        ColumnType::Int8 => i8::try_from(v).is_ok(),
        ColumnType::Int16 => i16::try_from(v).is_ok(),
        ColumnType::Int32 => i32::try_from(v).is_ok(),
        ColumnType::Int64 | ColumnType::TimestampNanos => true,
        _ => {
            return Err(KitError::Validation(format!(
                "{}.{}: expected {:?}, got integer",
                table.name, col.name, col.storage_type
            )))
        }
    };
    if !ok {
        return Err(KitError::Validation(format!(
            "{}.{}: integer {v} out of range for {:?}",
            table.name, col.name, col.storage_type
        )));
    }
    let f = v as f64;
    if let Some(min) = col.min {
        if f < min {
            return Err(KitError::Validation(format!(
                "{}.{}: must be at least {min}",
                table.name, col.name
            )));
        }
    }
    if let Some(max) = col.max {
        if f > max {
            return Err(KitError::Validation(format!(
                "{}.{}: must be at most {max}",
                table.name, col.name
            )));
        }
    }
    Ok(())
}

fn validate_float_bounds(table: &KitTable, col: &Column, v: f64) -> Result<()> {
    if !matches!(
        col.storage_type,
        ColumnType::Float32 | ColumnType::Float64 | ColumnType::Json
    ) {
        return Err(KitError::Validation(format!(
            "{}.{}: expected {:?}, got float",
            table.name, col.name, col.storage_type
        )));
    }
    if !v.is_finite() || (col.storage_type == ColumnType::Float32 && !(v as f32).is_finite()) {
        return Err(KitError::Validation(format!(
            "{}.{}: float value must be finite",
            table.name, col.name
        )));
    }
    if let Some(min) = col.min {
        if v < min {
            return Err(KitError::Validation(format!(
                "{}.{}: must be at least {min}",
                table.name, col.name
            )));
        }
    }
    if let Some(max) = col.max {
        if v > max {
            return Err(KitError::Validation(format!(
                "{}.{}: must be at most {max}",
                table.name, col.name
            )));
        }
    }
    Ok(())
}

fn validate_text_bounds(table: &KitTable, col: &Column, s: &str) -> Result<()> {
    if col.min_length.is_some() || col.max_length.is_some() {
        let len = s.chars().count();
        if let Some(min_len) = col.min_length {
            if len < min_len {
                return Err(KitError::Validation(format!(
                    "{}.{}: must have length at least {min_len}",
                    table.name, col.name
                )));
            }
        }
        if let Some(max_len) = col.max_length {
            if len > max_len {
                return Err(KitError::Validation(format!(
                    "{}.{}: must have length at most {max_len}",
                    table.name, col.name
                )));
            }
        }
    }
    Ok(())
}

fn validate_seq_len(table: &KitTable, col: &Column, len: usize) -> Result<()> {
    if let Some(min_len) = col.min_length {
        if len < min_len {
            return Err(KitError::Validation(format!(
                "{}.{}: must have length at least {min_len}",
                table.name, col.name
            )));
        }
    }
    if let Some(max_len) = col.max_length {
        if len > max_len {
            return Err(KitError::Validation(format!(
                "{}.{}: must have length at most {max_len}",
                table.name, col.name
            )));
        }
    }
    Ok(())
}

fn check_null_allowed(table: &KitTable, col: &Column) -> Result<()> {
    if matches!(
        col.embedding_source,
        Some(EmbeddingSource::GeneratedColumnSpec { .. })
    ) {
        return Ok(());
    }
    if !col.nullable {
        return Err(KitError::Validation(format!(
            "{}.{}: cannot be null",
            table.name, col.name
        )));
    }
    Ok(())
}

fn decode_sparse_bytes_validated(
    table: &KitTable,
    col: &Column,
    b: &[u8],
) -> Result<Vec<(u32, f32)>> {
    if b.len() < 8 {
        return Err(KitError::Validation(format!(
            "{}.{}: invalid sparse byte payload",
            table.name, col.name
        )));
    }
    let count = u64::from_le_bytes(b[..8].try_into().unwrap()) as usize;
    if b.len() != 8usize.saturating_add(count.saturating_mul(8)) {
        return Err(KitError::Validation(format!(
            "{}.{}: invalid sparse byte payload length",
            table.name, col.name
        )));
    }
    let mut terms = Vec::with_capacity(count);
    for i in 0..count {
        let off = 8 + i * 8;
        let tid = u32::from_le_bytes(b[off..off + 4].try_into().unwrap());
        let wt = f32::from_le_bytes(b[off + 4..off + 8].try_into().unwrap());
        if !wt.is_finite() {
            return Err(KitError::Validation(format!(
                "{}.{}: sparse weights must be finite",
                table.name, col.name
            )));
        }
        terms.push((tid, wt));
    }
    Ok(terms)
}

fn encode_sparse_terms_bincode(terms: &[(u32, f32)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + terms.len() * 8);
    out.extend_from_slice(&(terms.len() as u64).to_le_bytes());
    for &(tid, wt) in terms {
        out.extend_from_slice(&tid.to_le_bytes());
        out.extend_from_slice(&wt.to_le_bytes());
    }
    out
}

fn source_text_bytes_at<'a>(
    source: &'a BulkColumn,
    row_idx: usize,
    table_name: &str,
    source_name: &str,
) -> Result<Option<&'a [u8]>> {
    match source {
        BulkColumn::Text(v) => Ok(v[row_idx].as_deref().map(str::as_bytes)),
        BulkColumn::Bytes(v) => Ok(v[row_idx].as_deref()),
        BulkColumn::Json(v) => match &v[row_idx] {
            Value::Null => Ok(None),
            Value::String(s) => Ok(Some(s.as_bytes())),
            _ => Err(KitError::Validation(format!(
                "{table_name}.{source_name}: sparse_from source value must be string or null"
            ))),
        },
        _ => Err(KitError::Validation(format!(
            "{table_name}.{source_name}: sparse_from source column must be text or bytes"
        ))),
    }
}

fn extract_core_cell(
    table: &KitTable,
    col: &Column,
    data: &BulkColumn,
    columns: &HashMap<String, BulkColumn>,
    row_idx: usize,
) -> Result<CoreValue> {
    match data {
        BulkColumn::Int64(v) => match v[row_idx] {
            None => {
                check_null_allowed(table, col)?;
                Ok(CoreValue::Null)
            }
            Some(i) => {
                if matches!(col.storage_type, ColumnType::Float32 | ColumnType::Float64) {
                    let f = i as f64;
                    validate_float_bounds(table, col, f)?;
                    Ok(CoreValue::Float64(f))
                } else {
                    validate_int_bounds(table, col, i)?;
                    Ok(CoreValue::Int64(i))
                }
            }
        },
        BulkColumn::Float64(v) => match v[row_idx] {
            None => {
                check_null_allowed(table, col)?;
                Ok(CoreValue::Null)
            }
            Some(f) => {
                validate_float_bounds(table, col, f)?;
                Ok(CoreValue::Float64(f))
            }
        },
        BulkColumn::Bool(v) => match v[row_idx] {
            None => {
                check_null_allowed(table, col)?;
                Ok(CoreValue::Null)
            }
            Some(b) => {
                if col.storage_type != ColumnType::Bool {
                    return Err(KitError::Validation(format!(
                        "{}.{}: expected {:?}, got bool",
                        table.name, col.name, col.storage_type
                    )));
                }
                Ok(CoreValue::Bool(b))
            }
        },
        BulkColumn::Text(v) => match &v[row_idx] {
            None => {
                check_null_allowed(table, col)?;
                Ok(CoreValue::Null)
            }
            Some(s) => {
                if !matches!(
                    col.storage_type,
                    ColumnType::Text | ColumnType::Date | ColumnType::DateTime | ColumnType::Bytes
                ) {
                    return Err(KitError::Validation(format!(
                        "{}.{}: expected {:?}, got text",
                        table.name, col.name, col.storage_type
                    )));
                }
                validate_text_bounds(table, col, s)?;
                Ok(CoreValue::Bytes(s.as_bytes().to_vec()))
            }
        },
        BulkColumn::Bytes(v) => match &v[row_idx] {
            None => {
                check_null_allowed(table, col)?;
                Ok(CoreValue::Null)
            }
            Some(b) => {
                match col.storage_type {
                    ColumnType::Bytes => {
                        validate_seq_len(table, col, b.len())?;
                    }
                    ColumnType::Sparse => {
                        let terms = decode_sparse_bytes_validated(table, col, b)?;
                        validate_seq_len(table, col, terms.len())?;
                    }
                    ColumnType::Text => {
                        let s = std::str::from_utf8(b).map_err(|_| {
                            KitError::Validation(format!(
                                "{}.{}: text column bytes must be valid UTF-8",
                                table.name, col.name
                            ))
                        })?;
                        validate_text_bounds(table, col, s)?;
                    }
                    _ => {
                        return Err(KitError::Validation(format!(
                            "{}.{}: expected {:?}, got bytes",
                            table.name, col.name, col.storage_type
                        )));
                    }
                }
                Ok(CoreValue::Bytes(b.clone()))
            }
        },
        BulkColumn::Embedding(v) => match &v[row_idx] {
            None => {
                check_null_allowed(table, col)?;
                Ok(CoreValue::Null)
            }
            Some(vec) => {
                if col.storage_type != ColumnType::Embedding {
                    return Err(KitError::Validation(format!(
                        "{}.{}: expected {:?}, got embedding",
                        table.name, col.name, col.storage_type
                    )));
                }
                if let Some(dim) = col.embedding_dim {
                    if dim > 0 && vec.len() != dim as usize {
                        return Err(KitError::Validation(format!(
                            "{}.{}: expected embedding of dimension {dim}, got {}",
                            table.name,
                            col.name,
                            vec.len()
                        )));
                    }
                }
                validate_seq_len(table, col, vec.len())?;
                if vec.iter().any(|x| !x.is_finite()) {
                    return Err(KitError::Validation(format!(
                        "{}.{}: embedding values must be finite",
                        table.name, col.name
                    )));
                }
                Ok(CoreValue::Embedding(vec.clone()))
            }
        },
        BulkColumn::SparseTerms(v) => match &v[row_idx] {
            None => {
                check_null_allowed(table, col)?;
                Ok(CoreValue::Null)
            }
            Some(terms) => {
                if !matches!(col.storage_type, ColumnType::Sparse | ColumnType::Bytes) {
                    return Err(KitError::Validation(format!(
                        "{}.{}: expected {:?}, got sparse terms",
                        table.name, col.name, col.storage_type
                    )));
                }
                if terms.iter().any(|(_, w)| !w.is_finite()) {
                    return Err(KitError::Validation(format!(
                        "{}.{}: sparse weights must be finite",
                        table.name, col.name
                    )));
                }
                let encoded = encode_sparse_terms_bincode(terms);
                if col.storage_type == ColumnType::Bytes {
                    validate_seq_len(table, col, encoded.len())?;
                } else {
                    validate_seq_len(table, col, terms.len())?;
                }
                Ok(CoreValue::Bytes(encoded))
            }
        },
        BulkColumn::SparseFromText {
            source_column,
            vocab_mod,
        } => {
            let source = columns.get(source_column).ok_or_else(|| {
                KitError::Validation(format!(
                    "{}.{}: sparse_from references missing source column {source_column:?}",
                    table.name, col.name
                ))
            })?;
            match source_text_bytes_at(source, row_idx, &table.name, source_column)? {
                None => {
                    check_null_allowed(table, col)?;
                    Ok(CoreValue::Null)
                }
                Some(bytes) => {
                    let encoded = encode_sparse_text_v1(bytes, *vocab_mod);
                    if col.storage_type == ColumnType::Bytes {
                        validate_seq_len(table, col, encoded.len())?;
                    } else {
                        let term_count = encoded.len().saturating_sub(8) / 8;
                        validate_seq_len(table, col, term_count)?;
                    }
                    Ok(CoreValue::Bytes(encoded))
                }
            }
        }
        BulkColumn::Json(v) => {
            let val = &v[row_idx];
            if val.is_null() {
                check_null_allowed(table, col)?;
                return Ok(CoreValue::Null);
            }
            match (col.storage_type, val) {
                (ColumnType::Bool, Value::Bool(_)) => {}
                (
                    ColumnType::Int8
                    | ColumnType::Int16
                    | ColumnType::Int32
                    | ColumnType::Int64
                    | ColumnType::TimestampNanos,
                    Value::Number(n),
                ) => {
                    let i = n.as_i64().ok_or_else(|| {
                        KitError::Validation(format!(
                            "{}.{}: expected integer",
                            table.name, col.name
                        ))
                    })?;
                    validate_int_bounds(table, col, i)?;
                }
                (ColumnType::Float32 | ColumnType::Float64, Value::Number(n)) => {
                    let f = n.as_f64().ok_or_else(|| {
                        KitError::Validation(format!(
                            "{}.{}: expected finite number",
                            table.name, col.name
                        ))
                    })?;
                    validate_float_bounds(table, col, f)?;
                    return Ok(CoreValue::Float64(f));
                }
                (ColumnType::Text | ColumnType::Date | ColumnType::DateTime, Value::String(s)) => {
                    validate_text_bounds(table, col, s)?;
                }
                (ColumnType::Bytes, Value::Array(arr)) => {
                    validate_seq_len(table, col, arr.len())?;
                }
                (ColumnType::Bytes, Value::String(s)) => {
                    validate_text_bounds(table, col, s)?;
                }
                (ColumnType::Embedding, Value::Array(arr)) => {
                    if let Some(dim) = col.embedding_dim {
                        if dim > 0 && arr.len() != dim as usize {
                            return Err(KitError::Validation(format!(
                                "{}.{}: expected embedding of dimension {dim}, got {}",
                                table.name,
                                col.name,
                                arr.len()
                            )));
                        }
                    }
                    validate_seq_len(table, col, arr.len())?;
                    for elem in arr {
                        let f = elem.as_f64().ok_or_else(|| {
                            KitError::Validation(format!(
                                "{}.{}: embedding expects finite numbers",
                                table.name, col.name
                            ))
                        })?;
                        if !f.is_finite() {
                            return Err(KitError::Validation(format!(
                                "{}.{}: embedding values must be finite",
                                table.name, col.name
                            )));
                        }
                    }
                }
                (ColumnType::Sparse, Value::Array(arr)) => {
                    validate_seq_len(table, col, arr.len())?;
                }
                (ColumnType::Json, Value::Array(arr)) => {
                    validate_seq_len(table, col, arr.len())?;
                }
                (ColumnType::Json, Value::Object(obj)) => {
                    validate_seq_len(table, col, obj.len())?;
                }
                (ColumnType::Json, Value::String(s)) => {
                    validate_text_bounds(table, col, s)?;
                }
                (ColumnType::Json, Value::Number(n)) => {
                    if let Some(f) = n.as_f64() {
                        validate_float_bounds(table, col, f)?;
                    }
                }
                (ColumnType::Json, Value::Bool(_)) => {}
                _ => {
                    return Err(KitError::Validation(format!(
                        "{}.{}: value type does not match column type {:?}",
                        table.name, col.name, col.storage_type
                    )));
                }
            }
            json_to_core(val, col.storage_type)
        }
    }
}

fn bulk_column_to_json_value(
    table: &KitTable,
    col: &Column,
    data: &BulkColumn,
    columns: &HashMap<String, BulkColumn>,
    row_idx: usize,
) -> Result<Value> {
    Ok(match data {
        BulkColumn::Int64(v) => v[row_idx].map(Value::from).unwrap_or(Value::Null),
        BulkColumn::Float64(v) => match v[row_idx] {
            None => Value::Null,
            Some(f) => {
                if !f.is_finite() {
                    return Err(KitError::Validation(format!(
                        "{}.{}: float value must be finite",
                        table.name, col.name
                    )));
                }
                serde_json::Number::from_f64(f)
                    .map(Value::Number)
                    .ok_or_else(|| {
                        KitError::Validation(format!(
                            "{}.{}: float value must be finite",
                            table.name, col.name
                        ))
                    })?
            }
        },
        BulkColumn::Bool(v) => v[row_idx].map(Value::from).unwrap_or(Value::Null),
        BulkColumn::Text(v) => v[row_idx]
            .as_ref()
            .map(|s| Value::String(s.clone()))
            .unwrap_or(Value::Null),
        BulkColumn::Bytes(v) => match &v[row_idx] {
            None => Value::Null,
            Some(b) => {
                if col.storage_type == ColumnType::Sparse {
                    let terms = decode_sparse_bytes_validated(table, col, b)?;
                    Value::Array(
                        terms
                            .into_iter()
                            .map(|(t, w)| Value::Array(vec![Value::from(t), Value::from(w as f64)]))
                            .collect(),
                    )
                } else {
                    Value::Array(b.iter().map(|&x| Value::from(x)).collect())
                }
            }
        },
        BulkColumn::Embedding(v) => match &v[row_idx] {
            None => Value::Null,
            Some(vec) => {
                if vec.iter().any(|x| !x.is_finite()) {
                    return Err(KitError::Validation(format!(
                        "{}.{}: embedding values must be finite",
                        table.name, col.name
                    )));
                }
                serde_json::to_value(vec)?
            }
        },
        BulkColumn::SparseTerms(v) => match &v[row_idx] {
            None => Value::Null,
            Some(terms) => {
                if terms.iter().any(|(_, w)| !w.is_finite()) {
                    return Err(KitError::Validation(format!(
                        "{}.{}: sparse weights must be finite",
                        table.name, col.name
                    )));
                }
                if col.storage_type == ColumnType::Bytes {
                    let raw = encode_sparse_terms_bincode(terms);
                    Value::Array(raw.into_iter().map(Value::from).collect())
                } else {
                    Value::Array(
                        terms
                            .iter()
                            .map(|&(t, w)| {
                                Value::Array(vec![Value::from(t), Value::from(w as f64)])
                            })
                            .collect(),
                    )
                }
            }
        },
        BulkColumn::SparseFromText {
            source_column,
            vocab_mod,
        } => {
            let source = columns.get(source_column).ok_or_else(|| {
                KitError::Validation(format!(
                    "{}.{}: sparse_from references missing source column {source_column:?}",
                    table.name, col.name
                ))
            })?;
            match source_text_bytes_at(source, row_idx, &table.name, source_column)? {
                None => Value::Null,
                Some(bytes) => {
                    if col.storage_type == ColumnType::Bytes {
                        let raw = encode_sparse_text_v1(bytes, *vocab_mod);
                        Value::Array(raw.into_iter().map(Value::from).collect())
                    } else {
                        let terms = sparse_terms_from_text_v1(bytes, *vocab_mod);
                        Value::Array(
                            terms
                                .into_iter()
                                .map(|(t, w)| {
                                    Value::Array(vec![Value::from(t), Value::from(w as f64)])
                                })
                                .collect(),
                        )
                    }
                }
            }
        }
        BulkColumn::Json(v) => v[row_idx].clone(),
    })
}

/// Capture the live engine `(table_id, schema_id)` and verify that the live
/// engine table schema's column IDs, names, and physical types match the cached
/// Kit `Table` metadata before encoding cells against numeric column IDs.
fn bind_and_verify_live_schema(db: &Database, kit_table: &KitTable) -> Result<(u64, u64)> {
    let (table_id, schema_id) = db
        .raw()
        .table_identity(&kit_table.name)
        .map_err(KitError::from)?;
    let handle = db.raw().table(&kit_table.name).map_err(KitError::from)?;
    let guard = handle.lock();
    let live_schema = guard.schema();
    if live_schema.schema_id != schema_id {
        return Err(KitError::Conflict(format!(
            "schema changed concurrently for table '{}'",
            kit_table.name
        )));
    }
    if live_schema.columns.len() != kit_table.columns.len() {
        return Err(KitError::Migration(format!(
            "live engine schema for table '{}' does not match cached Kit schema",
            kit_table.name
        )));
    }
    for kit_col in &kit_table.columns {
        let Some(live_col) = live_schema
            .columns
            .iter()
            .find(|c| c.id == kit_col.id as u16)
        else {
            return Err(KitError::Migration(format!(
                "live engine schema for table '{}' is missing column '{}' (id {})",
                kit_table.name, kit_col.name, kit_col.id
            )));
        };
        if live_col.name != kit_col.name {
            return Err(KitError::Migration(format!(
                "live engine schema for table '{}' column id {} is '{}', expected '{}'",
                kit_table.name, kit_col.id, live_col.name, kit_col.name
            )));
        }
        let expected_ty = crate::schema::resolve_type(kit_col);
        if live_col.ty != expected_ty {
            return Err(KitError::Migration(format!(
                "live engine schema for table '{}' column '{}' has type {:?}, expected {:?}",
                kit_table.name, kit_col.name, live_col.ty, expected_ty
            )));
        }
    }
    Ok((table_id, schema_id))
}

fn pk_key_to_hot_bytes(key: &PkKey) -> Vec<u8> {
    match key {
        PkKey::Int(i) => CoreValue::Int64(*i).encode_key(),
        PkKey::Bytes(b) => CoreValue::Bytes(b.clone()).encode_key(),
        PkKey::Bool(b) => CoreValue::Bool(*b).encode_key(),
        PkKey::FloatBits(bits) => CoreValue::Float64(f64::from_bits(*bits)).encode_key(),
    }
}

impl Database {
    /// Verify that the current principal is authorized to execute `checkpoint`
    /// (`Permission::Ddl`). Used before committing bulk loads requested with
    /// `checkpoint = true` so callers without DDL permission fail cleanly before
    /// any write commits.
    pub fn require_checkpoint_permission(&self) -> Result<()> {
        self.raw().require(&Permission::Ddl).map_err(KitError::from)
    }

    /// Insert a columnar batch into `table` in a single durable transaction,
    /// returning the number of rows inserted.
    ///
    /// When the table has no Kit-only guard tables (unique constraints, foreign
    /// keys, composite primary keys, generated columns, or Kit-resolved
    /// defaults), rows are converted straight into engine-native `CoreValue`
    /// cells and committed via a single generation-bound
    /// `CoreTransaction::put_batch_bound` call with zero per-row JSON overhead.
    /// Tables with Kit-level guards fall back automatically to a single
    /// transactional `insert_many` after checking table insert authorization.
    pub fn bulk_load_columns(
        &self,
        table: &str,
        columns: HashMap<String, BulkColumn>,
    ) -> Result<usize> {
        if table.starts_with("__kit_") {
            return Err(KitError::Validation(format!(
                "cannot bulk load into reserved internal table '{table}'"
            )));
        }
        let kit_table = self
            .table(table)
            .ok_or_else(|| KitError::Validation(format!("unknown table '{table}'")))?
            .clone();

        for name in columns.keys() {
            if kit_table.column(name).is_none() {
                return Err(KitError::Validation(format!(
                    "unknown column '{name}' on table '{table}'"
                )));
            }
        }

        // Validate SparseFromText references and check all explicit column lengths match.
        let mut row_count: Option<usize> = None;
        for (name, col_data) in &columns {
            if let BulkColumn::SparseFromText { source_column, .. } = col_data {
                let target_col = kit_table.column(name).unwrap();
                if !matches!(
                    target_col.storage_type,
                    ColumnType::Sparse | ColumnType::Bytes
                ) {
                    return Err(KitError::Validation(format!(
                        "{table}.{name}: sparse_from target must have type 'sparse' or 'bytes'"
                    )));
                }
                match columns.get(source_column) {
                    None => {
                        return Err(KitError::Validation(format!(
                            "{table}.{name}: sparse_from source column '{source_column}' not provided"
                        )));
                    }
                    Some(BulkColumn::SparseFromText { .. }) => {
                        return Err(KitError::Validation(format!(
                            "{table}.{name}: sparse_from cannot chain from another derived column"
                        )));
                    }
                    Some(BulkColumn::Text(_) | BulkColumn::Bytes(_) | BulkColumn::Json(_)) => {}
                    Some(_) => {
                        return Err(KitError::Validation(format!(
                            "{table}.{name}: sparse_from source column '{source_column}' must be text or bytes"
                        )));
                    }
                }
                continue;
            }
            if let Some(len) = col_data.row_len() {
                match row_count {
                    None => row_count = Some(len),
                    Some(prev) if prev != len => {
                        return Err(KitError::Validation(format!(
                            "column '{name}' has length {len}, expected {prev}"
                        )));
                    }
                    Some(_) => {}
                }
            }
        }

        // Enforce table Insert authorization & live table existence UP FRONT
        // before reading any existing keys/guards (prevents unauthorized PK oracles).
        self.raw()
            .bulk_load(table, Vec::new())
            .map_err(KitError::from)?;

        let n = row_count.unwrap_or(0);
        if n == 0 {
            return Ok(0);
        }

        // Verify cached Kit schema matches live engine table generation and
        // column mapping BEFORE encoding cells or executing fallback writes.
        let (expected_table_id, expected_schema_id) =
            bind_and_verify_live_schema(self, &kit_table)?;

        if !can_use_core_fast_path(&kit_table, &columns) {
            let mut rows = Vec::with_capacity(n);
            for row_idx in 0..n {
                let mut map = Map::with_capacity(columns.len());
                // First pass: populate all non-derived columns so any defaulted
                // source column can be resolved before deriving SparseFromText.
                for (name, col_data) in &columns {
                    if matches!(col_data, BulkColumn::SparseFromText { .. }) {
                        continue;
                    }
                    let col = kit_table.column(name).unwrap();
                    let val =
                        bulk_column_to_json_value(&kit_table, col, col_data, &columns, row_idx)?;
                    map.insert(name.clone(), val);
                }
                // Second pass: resolve defaults on any null SparseFromText source
                // column so the stored source text and derived sparse vector agree.
                for (name, col_data) in &columns {
                    let BulkColumn::SparseFromText {
                        source_column,
                        vocab_mod,
                    } = col_data
                    else {
                        continue;
                    };
                    let col = kit_table.column(name).unwrap();
                    let src_col = kit_table.column(source_column).unwrap();
                    if matches!(map.get(source_column), None | Some(Value::Null)) {
                        if let Some(def) = &src_col.default {
                            let resolved = match def {
                                DefaultKind::Static(v) => v.clone(),
                                DefaultKind::Uuid => {
                                    Value::String(uuid::Uuid::new_v4().to_string())
                                }
                                DefaultKind::Now => {
                                    let now = crate::internal::iso_now();
                                    if src_col.storage_type == ColumnType::Date {
                                        Value::String(now[..10].to_string())
                                    } else {
                                        Value::String(now)
                                    }
                                }
                                DefaultKind::Sequence(seq_name) => {
                                    let next = self.allocate_sequence(seq_name, 1)?;
                                    Value::Number(next.into())
                                }
                                DefaultKind::CustomName(custom) => {
                                    let provider =
                                        self.default_providers.get(custom).ok_or_else(|| {
                                            KitError::Validation(format!(
                                                "custom default \"{custom}\" is not registered"
                                            ))
                                        })?;
                                    provider()
                                }
                            };
                            map.insert(source_column.clone(), resolved);
                        }
                    }
                    let derived = match map.get(source_column) {
                        None | Some(Value::Null) => Value::Null,
                        Some(Value::String(s)) => {
                            let bytes = s.as_bytes();
                            if col.storage_type == ColumnType::Bytes {
                                let raw = encode_sparse_text_v1(bytes, *vocab_mod);
                                Value::Array(raw.into_iter().map(Value::from).collect())
                            } else {
                                let terms = sparse_terms_from_text_v1(bytes, *vocab_mod);
                                Value::Array(
                                    terms
                                        .into_iter()
                                        .map(|(t, w)| {
                                            Value::Array(vec![
                                                Value::from(t),
                                                Value::from(w as f64),
                                            ])
                                        })
                                        .collect(),
                                )
                            }
                        }
                        Some(Value::Array(arr)) if src_col.storage_type == ColumnType::Bytes => {
                            let mut bytes = Vec::with_capacity(arr.len());
                            for v in arr {
                                let b = v
                                    .as_i64()
                                    .and_then(|x| u8::try_from(x).ok())
                                    .ok_or_else(|| {
                                        KitError::Validation(format!(
                                            "{table}.{source_column}: invalid byte in sparse_from source"
                                        ))
                                    })?;
                                bytes.push(b);
                            }
                            if col.storage_type == ColumnType::Bytes {
                                let raw = encode_sparse_text_v1(&bytes, *vocab_mod);
                                Value::Array(raw.into_iter().map(Value::from).collect())
                            } else {
                                let terms = sparse_terms_from_text_v1(&bytes, *vocab_mod);
                                Value::Array(
                                    terms
                                        .into_iter()
                                        .map(|(t, w)| {
                                            Value::Array(vec![
                                                Value::from(t),
                                                Value::from(w as f64),
                                            ])
                                        })
                                        .collect(),
                                )
                            }
                        }
                        Some(_) => {
                            return Err(KitError::Validation(format!(
                                "{table}.{source_column}: sparse_from source must be string, bytes, or null"
                            )));
                        }
                    };
                    map.insert(name.clone(), derived);
                }
                rows.push(map);
            }
            let mut txn = self.begin()?;
            txn.insert_many(table, rows)?;
            txn.commit()?;
            return Ok(n);
        }

        let pk_col_id: Option<u16> = if kit_table.primary_key.len() == 1
            && columns.contains_key(&kit_table.primary_key[0])
        {
            kit_table
                .column(&kit_table.primary_key[0])
                .map(|c| c.id as u16)
        } else {
            None
        };

        let mut batch_cells: Vec<Vec<(u16, CoreValue)>> = Vec::with_capacity(n);
        let mut incoming_pks: Vec<Option<PkKey>> = if pk_col_id.is_some() {
            Vec::with_capacity(n)
        } else {
            Vec::new()
        };

        for row_idx in 0..n {
            let mut cells: Vec<(u16, CoreValue)> = Vec::with_capacity(kit_table.columns.len());
            let mut row_pk: Option<PkKey> = None;

            for col in &kit_table.columns {
                if let Some(col_data) = columns.get(&col.name) {
                    let val = extract_core_cell(&kit_table, col, col_data, &columns, row_idx)?;
                    if Some(col.id as u16) == pk_col_id {
                        row_pk = core_value_to_pk_key(&val);
                    }
                    cells.push((col.id as u16, val));
                } else if col.default.is_some()
                    || matches!(
                        col.embedding_source,
                        Some(EmbeddingSource::GeneratedColumnSpec { .. })
                    )
                {
                    // Omitted defaulted / generated-embedding columns are filled by the engine.
                } else if col.nullable {
                    cells.push((col.id as u16, CoreValue::Null));
                } else {
                    return Err(KitError::Validation(format!(
                        "{}.{}: cannot be null",
                        kit_table.name, col.name
                    )));
                }
            }

            if pk_col_id.is_some() {
                incoming_pks.push(row_pk);
            }
            batch_cells.push(cells);
        }

        let mut core_txn = self.raw().begin();
        core_txn
            .put_batch_bound(table, expected_table_id, expected_schema_id, batch_cells)
            .map_err(KitError::from)?;

        if let Some(pk_id) = pk_col_id {
            let mut seen = HashSet::with_capacity(n);
            for pk in incoming_pks.iter().flatten() {
                if !seen.insert(pk.clone()) {
                    core_txn.rollback();
                    return Err(KitError::Duplicate(format!(
                        "duplicate primary key in bulk_load batch on '{table}'"
                    )));
                }
            }
            // Check against committed rows visible on this exact snapshot using
            // key-only HOT index probes (zero row-payload hydration), falling
            // back to a visible scan only if no HOT index serves Condition::Pk.
            let snapshot = core_txn.read_snapshot();
            let handle = self.raw().table(table).map_err(KitError::from)?;
            let mut guard = handle.lock();
            if guard.schema().schema_id != expected_schema_id {
                drop(guard);
                core_txn.rollback();
                return Err(KitError::Conflict(format!(
                    "schema changed concurrently for table '{table}'"
                )));
            }
            let mut need_scan_fallback = false;
            for key in &seen {
                let cond = mongreldb_core::query::Condition::Pk(pk_key_to_hot_bytes(key));
                match guard
                    .count_conditions(&[cond], snapshot)
                    .map_err(KitError::from)?
                {
                    Some(cnt) if cnt > 0 => {
                        drop(guard);
                        core_txn.rollback();
                        return Err(KitError::Duplicate(format!(
                            "primary key already exists on '{table}'"
                        )));
                    }
                    Some(_) => {}
                    None => {
                        need_scan_fallback = true;
                        break;
                    }
                }
            }
            if need_scan_fallback {
                let existing = guard.visible_rows(snapshot).map_err(KitError::from)?;
                for row in existing {
                    for (cid, val) in &row.columns {
                        if *cid == pk_id {
                            if let Some(key) = core_value_to_pk_key(val) {
                                if seen.contains(&key) {
                                    drop(guard);
                                    core_txn.rollback();
                                    return Err(KitError::Duplicate(format!(
                                        "primary key already exists on '{table}'"
                                    )));
                                }
                            }
                            break;
                        }
                    }
                }
            }
            drop(guard);
        }

        core_txn.commit().map_err(KitError::from)?;
        Ok(n)
    }

    /// Insert a row-oriented batch into `table` in a single durable transaction,
    /// returning the number of rows inserted (without re-materializing inserted
    /// rows back to the caller).
    pub fn bulk_load(&self, table: &str, rows: Vec<Map<String, Value>>) -> Result<usize> {
        if table.starts_with("__kit_") {
            return Err(KitError::Validation(format!(
                "cannot bulk load into reserved internal table '{table}'"
            )));
        }
        let kit_table = self
            .table(table)
            .ok_or_else(|| KitError::Validation(format!("unknown table '{table}'")))?
            .clone();

        // Check table Insert authorization & live existence up front.
        self.raw()
            .bulk_load(table, Vec::new())
            .map_err(KitError::from)?;

        let n = rows.len();
        if n == 0 {
            return Ok(0);
        }

        // Collect all referenced columns and validate names up front.
        let mut counts: HashMap<String, usize> = HashMap::new();
        for row in &rows {
            for k in row.keys() {
                if kit_table.column(k).is_none() {
                    return Err(KitError::Validation(format!(
                        "unknown column '{k}' on table '{table}'"
                    )));
                }
                *counts.entry(k.clone()).or_insert(0) += 1;
            }
        }

        // Handle all-default empty dicts (e.g. `bulk_load([{}, {}])`) and
        // partially omitted defaulted/generated columns cleanly via Kit's txn path.
        let has_partial_default = counts.iter().any(|(name, &cnt)| {
            cnt < n
                && kit_table
                    .column(name)
                    .is_some_and(|c| c.default.is_some() || c.generated)
        });
        if counts.is_empty() || has_partial_default {
            bind_and_verify_live_schema(self, &kit_table)?;
            let mut txn = self.begin()?;
            txn.insert_many(table, rows)?;
            txn.commit()?;
            return Ok(n);
        }

        let mut cols: HashMap<String, BulkColumn> = HashMap::with_capacity(counts.len());
        for name in counts.into_keys() {
            let mut vec = Vec::with_capacity(n);
            for row in &rows {
                vec.push(row.get(&name).cloned().unwrap_or(Value::Null));
            }
            cols.insert(name, BulkColumn::Json(vec));
        }

        self.bulk_load_columns(table, cols)
    }
}
