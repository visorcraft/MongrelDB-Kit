//! Schema/value conversion between the kit model and MongrelDB core.

use crate::error::{KitError, Result};
use mongreldb_core::constraint::{
    CheckConstraint as CoreCheckConstraint, CheckExpr, TableConstraints,
};
use mongreldb_core::memtable::Value as CoreValue;
use mongreldb_core::schema::{
    AnnOptions, AnnQuantization, ColumnDef, ColumnFlags, DefaultExpr, IndexDef, IndexKind,
    IndexOptions, LearnedRangeOptions, MinHashOptions, Schema as CoreSchema, TypeId,
};
use mongreldb_kit_core::schema::{
    Column, ColumnType, DefaultKind, EmbeddingSource as KitEmbeddingSource, Index as KitIndex,
    IndexKind as KitIndexKind, Table as KitTable,
};
use serde_json::{Map, Value};
use std::path::PathBuf;

/// Convert a kit table to a core schema.
///
/// Engine 0.46.x accepts column-level `enum_values`, CHECK constraints, and
/// `Static` / `Now` / `Uuid` defaults natively on `create_table`. This pass
/// lowers the kit model into those engine-native shapes so the kit doesn't
/// have to re-validate them on every write.
///
/// Kept kit-side:
/// - `DefaultKind::Sequence` / `DefaultKind::CustomName` cannot cross the
///   in-process boundary; resolved kit-side at write stage time.
pub fn to_core_schema(table: &KitTable) -> Result<CoreSchema> {
    let mut next_check_id: u16 = 1;
    let mut core_checks: Vec<CoreCheckConstraint> = Vec::new();
    let columns: Vec<ColumnDef> = table
        .columns
        .iter()
        .map(|c| ColumnDef {
            id: c.id as u16,
            name: c.name.clone(),
            ty: resolve_type(c),
            flags: to_core_flags(table, c),
            default_value: kit_default_to_core(&c.default, c.storage_type),
            // `None` = application-supplied (engine default). Explicit kit
            // sources lower into the core catalog for LocalModel/GeneratedColumn.
            embedding_source: c.embedding_source.as_ref().map(to_core_embedding_source),
        })
        .collect();

    for c in &table.columns {
        if let Some(variants) = &c.enum_values {
            if let Some(expr) = variants
                .iter()
                .map(|variant| {
                    CheckExpr::Eq(
                        Box::new(CheckExpr::Col(c.id as u16)),
                        Box::new(CheckExpr::Lit(CoreValue::Bytes(
                            variant.as_bytes().to_vec(),
                        ))),
                    )
                })
                .reduce(|left, right| CheckExpr::Or(Box::new(left), Box::new(right)))
            {
                let id = next_check_id;
                next_check_id = next_check_id.saturating_add(1);
                core_checks.push(CoreCheckConstraint {
                    id,
                    name: format!("{}_enum", c.name),
                    expr,
                });
            }
        }
        if let Some(pattern) = &c.regex {
            let id = next_check_id;
            next_check_id = next_check_id.saturating_add(1);
            core_checks.push(CoreCheckConstraint {
                id,
                name: format!("{}_regex", c.name),
                expr: CheckExpr::Regex {
                    col: c.id as u16,
                    pattern: pattern.clone(),
                    negated: false,
                    case_insensitive: false,
                    cached: std::sync::OnceLock::new(),
                },
            });
        }
    }

    for check in &table.check_constraints {
        let id = next_check_id;
        next_check_id = next_check_id.saturating_add(1);
        core_checks.push(CoreCheckConstraint {
            id,
            name: check.name.clone(),
            expr: lower_kit_check(&check.expr, table)?,
        });
    }
    for column in &table.columns {
        if let Some(expression) = &column.check_expr {
            let id = next_check_id;
            next_check_id = next_check_id.saturating_add(1);
            core_checks.push(CoreCheckConstraint {
                id,
                name: format!("{}_check", column.name),
                expr: lower_kit_check(expression, table)?,
            });
        }
    }

    let mut indexes: Vec<IndexDef> = Vec::new();
    for idx in &table.indexes {
        indexes.extend(to_core_indexes(table, idx)?);
    }
    for uq in &table.unique_constraints {
        for col_name in &uq.columns {
            if let Some(col) = table.column(col_name) {
                indexes.push(IndexDef {
                    name: format!("uq_{}_{}", uq.name, col_name),
                    column_id: col.id as u16,
                    kind: IndexKind::Bitmap,
                    predicate: None,
                    options: IndexOptions::default(),
                });
            }
        }
    }

    Ok(CoreSchema {
        schema_id: table.id as u64,
        columns,
        indexes,
        colocation: Vec::new(),
        constraints: TableConstraints {
            uniques: Vec::new(),
            foreign_keys: Vec::new(),
            checks: core_checks,
        },
        clustered: false,
    })
}

pub(crate) fn to_core_indexes(table: &KitTable, index: &KitIndex) -> Result<Vec<IndexDef>> {
    let kind = match index.kind {
        KitIndexKind::Bitmap => IndexKind::Bitmap,
        KitIndexKind::Fm => IndexKind::FmIndex,
        KitIndexKind::Ann => IndexKind::Ann,
        KitIndexKind::Sparse => IndexKind::Sparse,
        KitIndexKind::MinHash => IndexKind::MinHash,
        KitIndexKind::LearnedRange => IndexKind::LearnedRange,
        KitIndexKind::Bm25 => IndexKind::Bm25,
    };
    index
        .columns
        .iter()
        .map(|column_name| {
            let column = table.column(column_name).ok_or_else(|| {
                KitError::Validation(format!(
                    "index {:?} references unknown column {column_name:?}",
                    index.name
                ))
            })?;
            Ok(IndexDef {
                name: format!("{}_{}", index.name, column_name),
                column_id: column.id as u16,
                kind,
                predicate: index.predicate.clone(),
                options: IndexOptions {
                    ann: (kind == IndexKind::Ann).then_some({
                        use mongreldb_kit_core::schema::{
                            AnnAlgorithm as KitAnnAlgorithm, AnnQuantization as KitAnnQuantization,
                        };
                        let defaults = AnnOptions::default();
                        let algorithm = match index.ann_algorithm {
                            KitAnnAlgorithm::Hnsw => mongreldb_core::schema::AnnAlgorithm::Hnsw,
                            KitAnnAlgorithm::DiskAnn => {
                                mongreldb_core::schema::AnnAlgorithm::DiskAnn
                            }
                            KitAnnAlgorithm::Ivf => mongreldb_core::schema::AnnAlgorithm::Ivf,
                        };
                        let quantization = match index.ann_quantization {
                            KitAnnQuantization::BinarySign => AnnQuantization::BinarySign,
                            KitAnnQuantization::Dense => AnnQuantization::Dense,
                            KitAnnQuantization::Product {
                                num_subvectors,
                                bits,
                            } => AnnQuantization::Product {
                                num_subvectors,
                                bits,
                            },
                        };
                        let diskann = if algorithm == mongreldb_core::schema::AnnAlgorithm::DiskAnn
                        {
                            Some(mongreldb_core::schema::DiskAnnOptions {
                                r: index.ann_diskann_r.unwrap_or(
                                    defaults.diskann.as_ref().map(|d| d.r).unwrap_or(64),
                                ),
                                l: index.ann_diskann_l.unwrap_or(
                                    defaults.diskann.as_ref().map(|d| d.l).unwrap_or(128),
                                ),
                                beam_width: index.ann_diskann_beam_width.unwrap_or(
                                    defaults.diskann.as_ref().map(|d| d.beam_width).unwrap_or(8),
                                ),
                                alpha: index.ann_diskann_alpha.unwrap_or(
                                    defaults.diskann.as_ref().map(|d| d.alpha).unwrap_or(120),
                                ),
                            })
                        } else {
                            None
                        };
                        let ivf = if algorithm == mongreldb_core::schema::AnnAlgorithm::Ivf {
                            Some(mongreldb_core::schema::IvfOptions {
                                nlist: index.ann_ivf_nlist.unwrap_or(256),
                                nprobe: index.ann_ivf_nprobe.unwrap_or(8),
                                training_samples: index.ann_ivf_training_samples.unwrap_or(256_000),
                            })
                        } else {
                            None
                        };
                        let product =
                            matches!(quantization, AnnQuantization::Product { .. }).then(|| {
                                mongreldb_core::schema::ProductQuantizerOptions {
                                    training_samples: index
                                        .ann_pq_training_samples
                                        .unwrap_or(256_000),
                                    seed: index.ann_pq_seed.unwrap_or(0x9E37_79B9_7F4A_7C15),
                                    rerank_factor: index.ann_pq_rerank_factor.unwrap_or(5),
                                }
                            });
                        AnnOptions {
                            quantization,
                            algorithm,
                            diskann,
                            ivf,
                            product,
                            m: index.ann_m.unwrap_or(defaults.m),
                            ef_construction: index
                                .ann_ef_construction
                                .unwrap_or(defaults.ef_construction),
                            ef_search: index.ann_ef_search.unwrap_or(defaults.ef_search),
                        }
                    }),
                    minhash: (kind == IndexKind::MinHash).then_some(MinHashOptions {
                        permutations: index
                            .minhash_permutations
                            .unwrap_or_else(|| MinHashOptions::default().permutations),
                        bands: index
                            .minhash_bands
                            .unwrap_or_else(|| MinHashOptions::default().bands),
                    }),
                    learned_range: (kind == IndexKind::LearnedRange).then_some(
                        LearnedRangeOptions {
                            epsilon: index
                                .learned_range_epsilon
                                .unwrap_or_else(|| LearnedRangeOptions::default().epsilon),
                        },
                    ),
                    bm25: (kind == IndexKind::Bm25).then_some({
                        let defaults = mongreldb_core::index::Bm25Options::default();
                        mongreldb_core::index::Bm25Options {
                            k1: index.bm25_k1.unwrap_or(defaults.k1),
                            b: index.bm25_b.unwrap_or(defaults.b),
                            analyzer: mongreldb_core::index::AnalyzerConfig {
                                lowercase: index
                                    .bm25_lowercase
                                    .unwrap_or(defaults.analyzer.lowercase),
                                stopwords: index
                                    .bm25_stopwords
                                    .unwrap_or(defaults.analyzer.stopwords),
                                stemming: index.bm25_stemming.unwrap_or(defaults.analyzer.stemming),
                            },
                        }
                    }),
                },
            })
        })
        .collect()
}

fn lower_kit_check(expression: &str, table: &KitTable) -> Result<CheckExpr> {
    use mongreldb_kit_core::{CheckExpression, CheckOperand, CheckOperator};

    fn operand(operand: CheckOperand, table: &KitTable) -> Result<CheckExpr> {
        Ok(match operand {
            CheckOperand::Column(name) => CheckExpr::Col(
                table
                    .column(&name)
                    .ok_or_else(|| {
                        KitError::Validation(format!(
                            "check expression references unknown column {name:?}"
                        ))
                    })?
                    .id as u16,
            ),
            CheckOperand::Number(value)
                if value.fract() == 0.0 && value >= i64::MIN as f64 && value <= i64::MAX as f64 =>
            {
                CheckExpr::Lit(CoreValue::Int64(value as i64))
            }
            CheckOperand::Number(value) => CheckExpr::Lit(CoreValue::Float64(value)),
            CheckOperand::String(value) => CheckExpr::Lit(CoreValue::Bytes(value.into_bytes())),
            CheckOperand::Bool(value) => CheckExpr::Lit(CoreValue::Bool(value)),
            CheckOperand::Null => CheckExpr::Lit(CoreValue::Null),
        })
    }

    fn lower(expression: CheckExpression, table: &KitTable) -> Result<CheckExpr> {
        Ok(match expression {
            CheckExpression::Compare { left, op, right } => {
                let left = Box::new(operand(left, table)?);
                let right = Box::new(operand(right, table)?);
                match op {
                    CheckOperator::Eq => CheckExpr::Eq(left, right),
                    CheckOperator::Ne => CheckExpr::Ne(left, right),
                    CheckOperator::Lt => CheckExpr::Lt(left, right),
                    CheckOperator::Le => CheckExpr::Le(left, right),
                    CheckOperator::Gt => CheckExpr::Gt(left, right),
                    CheckOperator::Ge => CheckExpr::Ge(left, right),
                }
            }
            CheckExpression::And(left, right) => CheckExpr::And(
                Box::new(lower(*left, table)?),
                Box::new(lower(*right, table)?),
            ),
            CheckExpression::Or(left, right) => CheckExpr::Or(
                Box::new(lower(*left, table)?),
                Box::new(lower(*right, table)?),
            ),
            CheckExpression::Not(expression) => {
                CheckExpr::Not(Box::new(lower(*expression, table)?))
            }
        })
    }

    let parsed = mongreldb_kit_core::parse_check(expression)
        .map_err(|error| KitError::Validation(error.0))?;
    let lowered = lower(parsed, table)?;
    lowered.validate().map_err(KitError::from)?;
    Ok(lowered)
}

pub(crate) fn resolve_type(col: &Column) -> TypeId {
    if let Some(variants) = &col.enum_values {
        return TypeId::Enum {
            variants: variants.to_vec().into(),
        };
    }
    match col.storage_type {
        ColumnType::Embedding => TypeId::Embedding {
            dim: col.embedding_dim.unwrap_or(0),
        },
        other => to_core_type(other),
    }
}

/// Lower kit embedding-source metadata to the engine catalog shape.
pub fn to_core_embedding_source(source: &KitEmbeddingSource) -> mongreldb_core::EmbeddingSource {
    match source {
        KitEmbeddingSource::SuppliedByApplication => {
            mongreldb_core::EmbeddingSource::SuppliedByApplication
        }
        KitEmbeddingSource::LocalModel {
            model_path,
            model_id,
        } => mongreldb_core::EmbeddingSource::LocalModel {
            model_path: PathBuf::from(model_path),
            model_id: model_id.clone(),
        },
        KitEmbeddingSource::ConfiguredModel {
            provider_id,
            model_id,
            model_version,
        } => mongreldb_core::EmbeddingSource::ConfiguredModel {
            provider_id: provider_id.clone(),
            model_id: model_id.clone(),
            model_version: model_version.clone(),
        },
        KitEmbeddingSource::GeneratedColumn { provider } => {
            mongreldb_core::EmbeddingSource::GeneratedColumn {
                provider: provider.clone(),
            }
        }
        KitEmbeddingSource::GeneratedColumnSpec { spec } => {
            mongreldb_core::EmbeddingSource::GeneratedColumnSpec {
                spec: mongreldb_core::GeneratedEmbeddingSpec {
                    provider_id: spec.provider_id.clone(),
                    model_id: spec.model_id.clone(),
                    model_version: spec.model_version.clone(),
                    source_columns: spec.source_columns.iter().map(|id| *id as u16).collect(),
                    input_template: spec.input_template.clone(),
                    dimension: spec.dimension,
                    normalization: match spec.normalization {
                        mongreldb_kit_core::schema::EmbeddingSpecNormalization::None => {
                            mongreldb_core::EmbeddingNormalization::None
                        }
                        mongreldb_kit_core::schema::EmbeddingSpecNormalization::L2 => {
                            mongreldb_core::EmbeddingNormalization::L2
                        }
                    },
                    failure_policy: match spec.failure_policy {
                        mongreldb_kit_core::schema::EmbeddingWriteFailurePolicy::AbortWrite => {
                            mongreldb_core::EmbeddingFailurePolicy::AbortWrite
                        }
                    },
                },
            }
        }
    }
}

fn kit_default_to_core(default: &Option<DefaultKind>, ty: ColumnType) -> Option<DefaultExpr> {
    let k = default.as_ref()?;
    match k {
        DefaultKind::Static(v) => json_to_core(v, ty).ok().map(DefaultExpr::Static),
        DefaultKind::Now => Some(DefaultExpr::Now),
        DefaultKind::Uuid => Some(DefaultExpr::Uuid),
        // Sequence / CustomName are kit-only resolution paths; leave None so
        // the kit continues to apply them at write stage time.
        DefaultKind::Sequence(_) | DefaultKind::CustomName(_) => None,
    }
}

pub(crate) fn to_core_flags(table: &KitTable, column: &Column) -> ColumnFlags {
    let mut flags = ColumnFlags::empty();
    if column.nullable {
        flags = flags.with(ColumnFlags::NULLABLE);
    }
    // Core tables support at most one native primary-key column; composite
    // primary keys are enforced via `__pk_<table>` guard rows in Kit.
    if (table.primary_key.len() == 1 && table.primary_key[0] == column.name)
        || (table.primary_key.len() <= 1 && column.primary_key)
    {
        flags = flags.with(ColumnFlags::PRIMARY_KEY);
    }
    if column.encrypted {
        flags = flags.with(ColumnFlags::ENCRYPTED);
    }
    if column.encrypted_indexable {
        flags = flags.with(ColumnFlags::ENCRYPTED_INDEXABLE);
    }
    flags
}

pub(crate) fn to_core_type(ty: ColumnType) -> TypeId {
    match ty {
        ColumnType::Bool => TypeId::Bool,
        ColumnType::Int8 | ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => {
            TypeId::Int64
        }
        ColumnType::Float32 | ColumnType::Float64 => TypeId::Float64,
        ColumnType::Text
        | ColumnType::Bytes
        | ColumnType::Json
        | ColumnType::Date
        | ColumnType::DateTime => TypeId::Bytes,
        ColumnType::TimestampNanos => TypeId::Int64,
        ColumnType::Date64 => TypeId::Date64,
        ColumnType::Time64 => TypeId::Time64,
        ColumnType::Interval => TypeId::Interval,
        ColumnType::Decimal128 => TypeId::Decimal128 {
            precision: 38,
            scale: 2,
        },
        ColumnType::Uuid => TypeId::Uuid,
        ColumnType::JsonNative => TypeId::Json,
        ColumnType::Array => TypeId::Array { element_type: 0 },
        // Dimension is filled from the column's `embedding_dim` in
        // `to_core_schema`; a bare type has no dimension context.
        ColumnType::Embedding => TypeId::Embedding { dim: 0 },
        // Sparse vectors are stored as bincode'd `Vec<(u32, f32)>` in a Bytes
        // column; the Sparse index reads the tokens from those bytes.
        ColumnType::Sparse => TypeId::Bytes,
    }
}

/// Convert a JSON value to a core cell value using the column type for guidance.
pub fn json_to_core(value: &Value, ty: ColumnType) -> Result<CoreValue> {
    Ok(match value {
        Value::Null => CoreValue::Null,
        Value::Bool(b) => CoreValue::Bool(*b),
        Value::Number(n) => {
            if matches!(
                ty,
                ColumnType::Int8
                    | ColumnType::Int16
                    | ColumnType::Int32
                    | ColumnType::Int64
                    | ColumnType::TimestampNanos
            ) {
                let i = n
                    .as_i64()
                    .ok_or_else(|| KitError::Validation(format!("expected integer for {ty:?}")))?;
                let in_range = match ty {
                    ColumnType::Int8 => i8::try_from(i).is_ok(),
                    ColumnType::Int16 => i16::try_from(i).is_ok(),
                    ColumnType::Int32 => i32::try_from(i).is_ok(),
                    _ => true,
                };
                if !in_range {
                    return Err(KitError::Validation(format!(
                        "integer {i} out of range for {ty:?}"
                    )));
                }
                CoreValue::Int64(i)
            } else if matches!(ty, ColumnType::Float32 | ColumnType::Float64) {
                let f = n
                    .as_f64()
                    .ok_or_else(|| KitError::Validation("expected finite float".into()))?;
                if !f.is_finite() || (ty == ColumnType::Float32 && !(f as f32).is_finite()) {
                    return Err(KitError::Validation("float value must be finite".into()));
                }
                CoreValue::Float64(f)
            } else if let Some(i) = n.as_i64() {
                CoreValue::Int64(i)
            } else {
                let f = n
                    .as_f64()
                    .ok_or_else(|| KitError::Validation("expected finite number".into()))?;
                if !f.is_finite() {
                    return Err(KitError::Validation("number must be finite".into()));
                }
                CoreValue::Float64(f)
            }
        }
        Value::String(s) => CoreValue::Bytes(s.as_bytes().to_vec()),
        Value::Array(arr) => {
            if ty == ColumnType::Sparse {
                let mut terms: Vec<(u32, f32)> = Vec::with_capacity(arr.len());
                for pair in arr {
                    let p = pair
                        .as_array()
                        .ok_or_else(|| KitError::Validation("sparse expects pairs".into()))?;
                    if p.len() != 2 {
                        return Err(KitError::Validation(
                            "sparse pair must have exactly 2 elements".into(),
                        ));
                    }
                    let token_u64 = p[0]
                        .as_u64()
                        .ok_or_else(|| KitError::Validation("sparse token must be u32".into()))?;
                    let token = u32::try_from(token_u64).map_err(|_| {
                        KitError::Validation("sparse token out of u32 range".into())
                    })?;
                    let weight_f64 = p[1].as_f64().ok_or_else(|| {
                        KitError::Validation("sparse weight must be finite number".into())
                    })?;
                    let weight = weight_f64 as f32;
                    if !weight_f64.is_finite() || !weight.is_finite() {
                        return Err(KitError::Validation(
                            "sparse weight must be finite f32".into(),
                        ));
                    }
                    terms.push((token, weight));
                }
                CoreValue::Bytes(
                    bincode::serialize(&terms).map_err(|e| KitError::Validation(e.to_string()))?,
                )
            } else if ty == ColumnType::Embedding {
                let mut vec = Vec::with_capacity(arr.len());
                for v in arr {
                    let f64_val = v
                        .as_f64()
                        .ok_or_else(|| KitError::Validation("embedding expects numbers".into()))?;
                    let f32_val = f64_val as f32;
                    if !f64_val.is_finite() || !f32_val.is_finite() {
                        return Err(KitError::Validation(
                            "embedding values must be finite f32".into(),
                        ));
                    }
                    vec.push(f32_val);
                }
                CoreValue::Embedding(vec)
            } else if ty == ColumnType::Bytes {
                let mut bytes = Vec::with_capacity(arr.len());
                for v in arr {
                    let b = v
                        .as_i64()
                        .and_then(|n| u8::try_from(n).ok())
                        .ok_or_else(|| {
                            KitError::Validation(
                                "bytes array elements must be integers in 0..=255".into(),
                            )
                        })?;
                    bytes.push(b);
                }
                CoreValue::Bytes(bytes)
            } else {
                CoreValue::Bytes(serde_json::to_vec(value)?)
            }
        }
        Value::Object(_) => CoreValue::Bytes(serde_json::to_vec(value)?),
    })
}

/// Convert a core cell value back to JSON, guided by the column type.
pub fn core_to_json(value: &CoreValue, ty: ColumnType) -> Result<Value> {
    Ok(match (value, ty) {
        (CoreValue::Null, _) => Value::Null,
        (CoreValue::Bool(b), _) => Value::Bool(*b),
        (CoreValue::Int64(i), ColumnType::Int8) => Value::Number((*i as i8).into()),
        (CoreValue::Int64(i), ColumnType::Int16) => Value::Number((*i as i16).into()),
        (CoreValue::Int64(i), ColumnType::Int32) => Value::Number((*i as i32).into()),
        (CoreValue::Int64(i), ColumnType::Int64) => Value::Number((*i).into()),
        (CoreValue::Int64(i), ColumnType::TimestampNanos) => Value::Number((*i).into()),
        (CoreValue::Int64(i), _) => Value::Number((*i).into()),
        (CoreValue::Float64(f), ColumnType::Float32) => serde_json::to_value(*f as f32)?,
        (CoreValue::Float64(f), _) => serde_json::to_value(*f)?,
        (CoreValue::Bytes(b), ColumnType::Sparse) => {
            let terms: Vec<(u32, f32)> =
                bincode::deserialize(b).map_err(|e| KitError::Validation(e.to_string()))?;
            Value::Array(
                terms
                    .into_iter()
                    .map(|(t, w)| Value::Array(vec![Value::from(t), Value::from(w as f64)]))
                    .collect(),
            )
        }
        (CoreValue::Bytes(b), ColumnType::Bytes) => {
            Value::Array(b.iter().map(|x| Value::Number((*x).into())).collect())
        }
        (CoreValue::Bytes(b), _) => match std::str::from_utf8(b) {
            Ok(s) => Value::String(s.to_string()),
            Err(_) => Value::Array(b.iter().map(|x| Value::Number((*x).into())).collect()),
        },
        (CoreValue::Embedding(v), _) => serde_json::to_value(v)?,
        (CoreValue::GeneratedEmbedding(value), _) => serde_json::to_value(&value.vector)?,
        (CoreValue::Decimal(d), _) => Value::String(d.to_string()),
        (
            CoreValue::Interval {
                months,
                days,
                nanos,
            },
            _,
        ) => {
            serde_json::json!({ "months": months, "days": days, "nanos": nanos })
        }
        (CoreValue::Uuid(b), _) => {
            let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
            serde_json::Value::String(hex)
        }
        (CoreValue::Json(b), _) => serde_json::from_slice(b.as_slice())
            .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(b).into_owned())),
    })
}

/// Build a JSON row from a core row and a kit table definition.
pub fn core_row_to_json(row: &mongreldb_core::memtable::Row, table: &KitTable) -> Result<Row> {
    let mut values = Map::new();
    for col in &table.columns {
        let v = row
            .columns
            .get(&(col.id as u16))
            .cloned()
            .unwrap_or(CoreValue::Null);
        values.insert(col.name.clone(), core_to_json(&v, col.storage_type)?);
    }
    Ok(Row {
        row_id: row.row_id.0,
        values,
    })
}

/// A kit row, identified by its internal storage row id and column values.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub row_id: u64,
    pub values: Map<String, Value>,
}

impl Row {
    /// Extract the primary-key value(s) as a JSON value.
    ///
    /// Single-column primary keys return the scalar value; composite keys return
    /// an object.
    pub fn pk(&self, table: &KitTable) -> Option<Value> {
        if table.primary_key.len() == 1 {
            self.values.get(&table.primary_key[0]).cloned()
        } else {
            let mut obj = Map::new();
            for name in &table.primary_key {
                obj.insert(
                    name.clone(),
                    self.values.get(name).cloned().unwrap_or(Value::Null),
                );
            }
            Some(Value::Object(obj))
        }
    }
}

/// Extract the primary-key value(s) from a JSON value map.
pub fn pk_value(values: &Map<String, Value>, table: &KitTable) -> Option<Value> {
    if table.primary_key.len() == 1 {
        values.get(&table.primary_key[0]).cloned()
    } else {
        let mut obj = Map::new();
        for name in &table.primary_key {
            obj.insert(
                name.clone(),
                values.get(name).cloned().unwrap_or(Value::Null),
            );
        }
        Some(Value::Object(obj))
    }
}

/// Convert a primary-key value into the column values for lookup.
pub fn pk_to_map(pk: &Value, table: &KitTable) -> Result<Map<String, Value>> {
    let mut map = Map::new();
    match pk {
        Value::Object(obj) => {
            for name in &table.primary_key {
                let v = obj
                    .get(name)
                    .cloned()
                    .ok_or_else(|| KitError::Validation(format!("missing pk column {name}")))?;
                map.insert(name.clone(), v);
            }
        }
        scalar if table.primary_key.len() == 1 => {
            map.insert(table.primary_key[0].clone(), scalar.clone());
        }
        _ => {
            return Err(KitError::Validation(
                "primary key value shape mismatch".into(),
            ))
        }
    }
    Ok(map)
}

/// Build a core cell vector from a JSON row and kit table definition.
pub fn row_to_core_cells(
    values: &Map<String, Value>,
    table: &KitTable,
) -> Result<Vec<(u16, CoreValue)>> {
    let mut cells = Vec::with_capacity(table.columns.len());
    for col in &table.columns {
        let v = values.get(&col.name).cloned().unwrap_or(Value::Null);
        cells.push((col.id as u16, json_to_core(&v, col.storage_type)?));
    }
    Ok(cells)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongreldb_core::constraint::CheckExpr;
    use mongreldb_kit_core::schema::{Column, DefaultKind, Table as KitTable};
    use serde_json::json;

    fn kit_text_column(
        id: u32,
        name: &str,
        enum_values: Option<Vec<String>>,
        regex: Option<String>,
        default: Option<DefaultKind>,
    ) -> Column {
        let mut c = Column::new(id, name, ColumnType::Text);
        c.enum_values = enum_values;
        c.regex = regex;
        c.default = default;
        c
    }

    fn envelope_table(columns: Vec<Column>) -> KitTable {
        KitTable {
            id: 1,
            name: "envelope".into(),
            columns,
            primary_key: vec!["id".into()],
            indexes: vec![],
            foreign_keys: vec![],
            unique_constraints: vec![],
            check_constraints: vec![],
        }
    }

    #[test]
    fn generated_embedding_serializes_as_vector_json() {
        let value =
            CoreValue::GeneratedEmbedding(Box::new(mongreldb_core::GeneratedEmbeddingValue {
                vector: vec![1.0, -2.0],
                metadata: mongreldb_core::GeneratedEmbeddingMetadata {
                    provider_id: "provider".into(),
                    model_id: "model".into(),
                    model_version: "1".into(),
                    preprocessing_version: "1".into(),
                    source_fingerprint: [7; 32],
                    status: mongreldb_core::EmbeddingGenerationStatus::Ready,
                    last_error_category: None,
                    attempt_count: 1,
                    semantic_identity: mongreldb_core::EmbeddingProviderRef {
                        provider_id: "provider".into(),
                        provider_version: "1".into(),
                        model_id: "model".into(),
                        model_version: "1".into(),
                        model_artifact_sha256: [1; 32],
                        tokenizer_sha256: [2; 32],
                        preprocessing_sha256: [3; 32],
                        dimension: 2,
                        normalization: mongreldb_core::EmbeddingNormalization::None,
                    },
                    provider_registry_generation: 1,
                },
            }));
        assert_eq!(
            core_to_json(&value, ColumnType::Embedding).unwrap(),
            json!([1.0, -2.0])
        );
    }

    #[test]
    fn dense_ann_lowers_to_cosine_engine_index() {
        let mut embedding = Column::new(2, "embedding", ColumnType::Embedding);
        embedding.embedding_dim = Some(3);
        let mut table = envelope_table(vec![kit_text_column(1, "id", None, None, None), embedding]);
        table.indexes.push(mongreldb_kit_core::Index {
            name: "idx_embedding".into(),
            columns: vec!["embedding".into()],
            unique: false,
            kind: KitIndexKind::Ann,
            ann_quantization: mongreldb_kit_core::AnnQuantization::Dense,
            predicate: Some("embedding IS NOT NULL".into()),
            ann_m: Some(24),
            ann_ef_construction: Some(96),
            ann_ef_search: Some(48),
            ..Default::default()
        });
        let core = to_core_schema(&table).unwrap();
        assert_eq!(
            core.indexes[0].options.ann.as_ref().unwrap().quantization,
            AnnQuantization::Dense
        );
        assert_eq!(
            core.indexes[0].predicate.as_deref(),
            Some("embedding IS NOT NULL")
        );
        assert_eq!(core.indexes[0].options.ann.as_ref().unwrap().m, 24);
        assert_eq!(
            core.indexes[0]
                .options
                .ann
                .as_ref()
                .unwrap()
                .ef_construction,
            96
        );
        assert_eq!(core.indexes[0].options.ann.as_ref().unwrap().ef_search, 48);
    }

    #[test]
    fn enum_values_lower_to_engine_enum_type() {
        let table = envelope_table(vec![
            kit_text_column(1, "id", None, None, None),
            kit_text_column(
                2,
                "role",
                Some(vec!["user".into(), "admin".into()]),
                None,
                None,
            ),
        ]);
        let core = to_core_schema(&table).unwrap();
        let role = core.columns.iter().find(|c| c.name == "role").unwrap();
        match &role.ty {
            TypeId::Enum { variants } => {
                assert_eq!(
                    variants.as_ref(),
                    &["user".to_string(), "admin".to_string()]
                )
            }
            other => panic!("expected TypeId::Enum, got {other:?}"),
        }
        assert_eq!(role.default_value, None);
        let check = &core.constraints.checks[0];
        assert_eq!(check.name, "role_enum");
        let valid = std::collections::HashMap::from([(2, CoreValue::Bytes(b"user".to_vec()))]);
        let invalid = std::collections::HashMap::from([(2, CoreValue::Bytes(b"owner".to_vec()))]);
        assert!(check.expr.satisfied(&valid));
        assert!(!check.expr.satisfied(&invalid));
    }

    #[test]
    fn regex_lower_to_engine_check_constraint() {
        let table = envelope_table(vec![
            kit_text_column(1, "id", None, None, None),
            kit_text_column(2, "slug", None, Some("^[a-z0-9-]+$".into()), None),
        ]);
        let core = to_core_schema(&table).unwrap();
        assert_eq!(core.constraints.checks.len(), 1, "{:?}", core.constraints);
        let check = &core.constraints.checks[0];
        assert_eq!(check.name, "slug_regex");
        match &check.expr {
            CheckExpr::Regex {
                col,
                pattern,
                negated,
                case_insensitive,
                ..
            } => {
                assert_eq!(*col, 2);
                assert_eq!(pattern, "^[a-z0-9-]+$");
                assert!(!*negated);
                assert!(!*case_insensitive);
            }
            other => panic!("expected CheckExpr::Regex, got {other:?}"),
        }
    }

    #[test]
    fn static_now_uuid_defaults_lower_to_engine_default_expr() {
        let mut static_col = kit_text_column(3, "label", None, None, None);
        static_col.default = Some(DefaultKind::Static(json!("draft")));
        let mut now_col = kit_text_column(4, "created", None, None, None);
        now_col.default = Some(DefaultKind::Now);
        let mut uuid_col = kit_text_column(5, "uuid", None, None, None);
        uuid_col.default = Some(DefaultKind::Uuid);
        let mut seq_col = kit_text_column(6, "seq", None, None, None);
        seq_col.default = Some(DefaultKind::Sequence("seq_users".into()));
        let mut custom_col = kit_text_column(7, "custom", None, None, None);
        custom_col.default = Some(DefaultKind::CustomName("named_fn".into()));

        let table = envelope_table(vec![
            kit_text_column(1, "id", None, None, None),
            static_col,
            now_col,
            uuid_col,
            seq_col,
            custom_col,
        ]);
        let core = to_core_schema(&table).unwrap();
        let by = |n: &str| core.columns.iter().find(|c| c.name == n).unwrap();

        assert!(matches!(
            by("label").default_value,
            Some(DefaultExpr::Static(CoreValue::Bytes(_)))
        ));
        assert!(matches!(
            by("created").default_value,
            Some(DefaultExpr::Now)
        ));
        assert!(matches!(by("uuid").default_value, Some(DefaultExpr::Uuid)));
        // Kit-only shapes stay kit-side (None = no engine default).
        assert_eq!(by("seq").default_value, None);
        assert_eq!(by("custom").default_value, None);
    }

    #[test]
    fn embedding_source_kinds_lower_to_core_catalog() {
        use mongreldb_kit_core::schema::EmbeddingSource as KitSrc;

        let mut app = Column::new(2, "app_vec", ColumnType::Embedding);
        app.embedding_dim = Some(4);
        app.embedding_source = Some(KitSrc::SuppliedByApplication);

        let mut local = Column::new(3, "local_vec", ColumnType::Embedding);
        local.embedding_dim = Some(4);
        local.embedding_source = Some(KitSrc::LocalModel {
            model_path: "/models/demo".into(),
            model_id: "demo".into(),
        });

        let mut gen = Column::new(4, "gen_vec", ColumnType::Embedding);
        gen.embedding_dim = Some(8);
        gen.embedding_source = Some(KitSrc::GeneratedColumn {
            provider: "my-provider".into(),
        });

        let mut omitted = Column::new(5, "omit_vec", ColumnType::Embedding);
        omitted.embedding_dim = Some(4);
        // embedding_source left None → application-supplied default

        let mut generated_spec = Column::new(6, "generated_spec_vec", ColumnType::Embedding);
        generated_spec.embedding_dim = Some(4);
        generated_spec.embedding_source = Some(KitSrc::GeneratedColumnSpec {
            spec: mongreldb_kit_core::schema::GeneratedEmbeddingSpec {
                provider_id: "provider".into(),
                model_id: "model".into(),
                model_version: "1".into(),
                source_columns: vec![1],
                input_template: "{id}".into(),
                dimension: 4,
                normalization: mongreldb_kit_core::schema::EmbeddingSpecNormalization::None,
                failure_policy: mongreldb_kit_core::schema::EmbeddingWriteFailurePolicy::AbortWrite,
            },
        });

        let table = envelope_table(vec![
            kit_text_column(1, "id", None, None, None),
            app,
            local,
            gen,
            omitted,
            generated_spec,
        ]);
        let core = to_core_schema(&table).unwrap();
        let by = |n: &str| core.columns.iter().find(|c| c.name == n).unwrap();

        assert_eq!(
            by("app_vec").embedding_source,
            Some(mongreldb_core::EmbeddingSource::SuppliedByApplication)
        );
        assert_eq!(
            by("local_vec").embedding_source,
            Some(mongreldb_core::EmbeddingSource::LocalModel {
                model_path: PathBuf::from("/models/demo"),
                model_id: "demo".into(),
            })
        );
        assert_eq!(
            by("gen_vec").embedding_source,
            Some(mongreldb_core::EmbeddingSource::GeneratedColumn {
                provider: "my-provider".into(),
            })
        );
        assert_eq!(by("omit_vec").embedding_source, None);
        assert!(matches!(
            by("generated_spec_vec").embedding_source,
            Some(mongreldb_core::EmbeddingSource::GeneratedColumnSpec { .. })
        ));
    }

    #[test]
    fn table_and_column_checks_lower_to_engine() {
        let mut balance = Column::new(2, "balance", ColumnType::Int64);
        balance.check_expr = Some("balance <= 100".into());
        let mut table = envelope_table(vec![kit_text_column(1, "id", None, None, None), balance]);
        table.check_constraints = vec![mongreldb_kit_core::schema::CheckConstraint {
            name: "balance_positive".into(),
            expr: "balance > 0 AND id > 0".into(),
        }];
        let core = to_core_schema(&table).unwrap();
        assert_eq!(core.constraints.checks.len(), 2);
        let valid =
            std::collections::HashMap::from([(1, CoreValue::Int64(1)), (2, CoreValue::Int64(50))]);
        let invalid =
            std::collections::HashMap::from([(1, CoreValue::Int64(1)), (2, CoreValue::Int64(101))]);
        assert!(core
            .constraints
            .checks
            .iter()
            .all(|check| check.expr.satisfied(&valid)));
        assert!(core
            .constraints
            .checks
            .iter()
            .any(|check| !check.expr.satisfied(&invalid)));

        table.check_constraints[0].expr = "missing > 0".into();
        assert!(to_core_schema(&table).is_err());
    }
}
