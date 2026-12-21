use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use pylon_expr::Expr;
use pylon_expr::serde::WireDataType;
use pylon_sql::AggFunc;
use serde::{Deserialize, Serialize};

use crate::{AggregateSpec, PlanError, logical::AggExpr};

pub const PARTIAL_AGGREGATE_METADATA_KEY: &str = "pylon.partial_aggregate";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartialAggKind {
    Count,
    CountDistinct,
    Sum,
    Min,
    Max,
    AvgSum,
    AvgCount,
}

impl PartialAggKind {
    fn output_func(self) -> AggFunc {
        match self {
            Self::Count | Self::CountDistinct | Self::AvgCount => AggFunc::Count,
            Self::Sum | Self::AvgSum => AggFunc::Sum,
            Self::Min => AggFunc::Min,
            Self::Max => AggFunc::Max,
        }
    }

    pub fn merge_func(self) -> AggFunc {
        match self {
            Self::CountDistinct => AggFunc::Count,
            Self::Min => AggFunc::Min,
            Self::Max => AggFunc::Max,
            Self::Count | Self::Sum | Self::AvgSum | Self::AvgCount => AggFunc::Sum,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "role", content = "kind", rename_all = "snake_case")]
pub enum PartialAggregateRole {
    Output(PartialAggKind),
    Payload(PartialAggKind),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartialAggregateField {
    pub name: String,
    pub data_type: WireDataType,
    pub nullable: bool,
}

impl PartialAggregateField {
    fn new(
        name: impl Into<String>,
        data_type: &DataType,
        nullable: bool,
    ) -> Result<Self, PlanError> {
        Ok(Self {
            name: name.into(),
            data_type: WireDataType::try_from(data_type)
                .map_err(|error| PlanError::Internal(error.to_string()))?,
            nullable,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartialAggregateValue {
    pub kind: PartialAggKind,
    pub field: PartialAggregateField,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartialAggregateEnvelope {
    pub keys: Vec<PartialAggregateField>,
    pub values: Vec<PartialAggregateValue>,
}

impl TryFrom<&AggregateSpec> for PartialAggregateEnvelope {
    type Error = PlanError;

    fn try_from(spec: &AggregateSpec) -> Result<Self, Self::Error> {
        let keys = spec
            .keys
            .iter()
            .enumerate()
            .map(|(index, key)| {
                PartialAggregateField::new(format!("pylon_key_{index}"), &key.data_type(), true)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut values = Vec::new();
        for agg in &spec.aggs {
            match agg.func {
                AggFunc::Count if agg.distinct => values.push(PartialAggregateValue {
                    kind: PartialAggKind::CountDistinct,
                    field: PartialAggregateField::new("pylon_distinct", &DataType::Binary, true)?,
                }),
                AggFunc::Count => values.push(PartialAggregateValue {
                    kind: PartialAggKind::Count,
                    field: PartialAggregateField::new("pylon_count", &DataType::Int64, true)?,
                }),
                AggFunc::Sum => values.push(PartialAggregateValue {
                    kind: PartialAggKind::Sum,
                    field: PartialAggregateField::new("pylon_sum", &agg.data_type, true)?,
                }),
                AggFunc::Min => values.push(PartialAggregateValue {
                    kind: PartialAggKind::Min,
                    field: PartialAggregateField::new("pylon_min", &agg.data_type, true)?,
                }),
                AggFunc::Max => values.push(PartialAggregateValue {
                    kind: PartialAggKind::Max,
                    field: PartialAggregateField::new("pylon_max", &agg.data_type, true)?,
                }),
                AggFunc::Avg => {
                    let sum_type = avg_sum_type(agg);
                    values.push(PartialAggregateValue {
                        kind: PartialAggKind::AvgSum,
                        field: PartialAggregateField::new("pylon_avg_sum", &sum_type, true)?,
                    });
                    values.push(PartialAggregateValue {
                        kind: PartialAggKind::AvgCount,
                        field: PartialAggregateField::new(
                            "pylon_avg_count",
                            &DataType::Int64,
                            true,
                        )?,
                    });
                }
            }
        }
        Ok(Self { keys, values })
    }
}

impl PartialAggregateEnvelope {
    pub fn key_expressions(&self) -> Result<Vec<Expr>, PlanError> {
        self.keys
            .iter()
            .enumerate()
            .map(|(index, field)| {
                Ok(Expr::column(
                    index,
                    field.name.as_str(),
                    arrow_data_type(&field.data_type)?,
                ))
            })
            .collect()
    }

    pub fn key_fields(&self) -> Result<Vec<Field>, PlanError> {
        self.keys
            .iter()
            .map(|field| {
                Ok(Field::new(
                    field.name.clone(),
                    arrow_data_type(&field.data_type)?,
                    field.nullable,
                ))
            })
            .collect()
    }

    pub fn schema(&self) -> Result<SchemaRef, PlanError> {
        let mut fields = self.key_fields()?;
        for value in &self.values {
            fields.push(Field::new(
                value.field.name.clone(),
                arrow_data_type(&value.field.data_type)?,
                value.field.nullable,
            ));
        }
        let metadata = self.metadata()?;
        Ok(Arc::new(Schema::new_with_metadata(fields, metadata)))
    }

    pub fn from_schema(schema: &Schema) -> Result<Option<Self>, PlanError> {
        let Some(metadata) = schema.metadata().get(PARTIAL_AGGREGATE_METADATA_KEY) else {
            return Ok(None);
        };
        let envelope: Self = serde_json::from_str(metadata).map_err(|error| {
            PlanError::Internal(format!("invalid partial aggregate envelope: {error}"))
        })?;
        envelope.validate_schema(schema)?;
        Ok(Some(envelope))
    }

    fn metadata(&self) -> Result<HashMap<String, String>, PlanError> {
        let json = serde_json::to_string(self).map_err(|error| {
            PlanError::Internal(format!("encode partial aggregate envelope: {error}"))
        })?;
        Ok(HashMap::from([(
            PARTIAL_AGGREGATE_METADATA_KEY.to_string(),
            json,
        )]))
    }

    fn validate_schema(&self, schema: &Schema) -> Result<(), PlanError> {
        let fields = schema.fields();
        if fields.len() != self.keys.len() + self.values.len() {
            return Err(PlanError::Internal(
                "partial aggregate schema column count does not match envelope".into(),
            ));
        }
        let expected = self
            .keys
            .iter()
            .map(|field| (field, None))
            .chain(
                self.values
                    .iter()
                    .map(|value| (&value.field, Some(value.kind))),
            )
            .collect::<Vec<_>>();
        for (index, (expected_field, expected_kind)) in expected.iter().enumerate() {
            let field = &fields[index];
            if *field.name() != expected_field.name
                || field.is_nullable() != expected_field.nullable
                || *field.data_type() != arrow_data_type(&expected_field.data_type)?
            {
                return Err(PlanError::Internal(
                    "partial aggregate schema field does not match envelope".into(),
                ));
            }
            if let Some(expected_kind) = expected_kind
                && self.values[index - self.keys.len()].kind != *expected_kind
            {
                return Err(PlanError::Internal(
                    "partial aggregate schema kind does not match envelope".into(),
                ));
            }
        }
        Ok(())
    }
}

pub fn partial_aggregate_envelope(
    spec: &AggregateSpec,
) -> Result<PartialAggregateEnvelope, PlanError> {
    PartialAggregateEnvelope::try_from(spec)
}

pub fn partial_aggregate_schema(spec: &AggregateSpec) -> Result<SchemaRef, PlanError> {
    partial_aggregate_envelope(spec)?.schema()
}

pub fn partial_aggregate_spec(spec: &AggregateSpec) -> Result<AggregateSpec, PlanError> {
    let envelope = partial_aggregate_envelope(spec)?;
    let mut values = envelope.values.iter();
    let mut aggs = Vec::new();
    for agg in &spec.aggs {
        match agg.func {
            AggFunc::Count => {
                let expected = if agg.distinct {
                    PartialAggKind::CountDistinct
                } else {
                    PartialAggKind::Count
                };
                let value = next_value(&mut values, expected)?;
                aggs.push(partial_output_agg(agg, value)?);
            }
            AggFunc::Sum => {
                let value = next_value(&mut values, PartialAggKind::Sum)?;
                aggs.push(partial_output_agg(agg, value)?);
            }
            AggFunc::Min => {
                let value = next_value(&mut values, PartialAggKind::Min)?;
                aggs.push(partial_output_agg(agg, value)?);
            }
            AggFunc::Max => {
                let value = next_value(&mut values, PartialAggKind::Max)?;
                aggs.push(partial_output_agg(agg, value)?);
            }
            AggFunc::Avg => {
                let sum = next_value(&mut values, PartialAggKind::AvgSum)?;
                let count = next_value(&mut values, PartialAggKind::AvgCount)?;
                aggs.push(partial_output_agg(agg, sum)?);
                aggs.push(partial_output_agg(agg, count)?);
            }
        }
    }
    Ok(AggregateSpec {
        keys: spec.keys.clone(),
        aggs,
        schema: envelope.schema()?,
    })
}

fn avg_sum_type(agg: &AggExpr) -> DataType {
    agg.arg
        .as_ref()
        .map_or(DataType::Null, |arg| arg.data_type())
}

fn arrow_data_type(value: &WireDataType) -> Result<DataType, PlanError> {
    DataType::try_from(value.clone()).map_err(|error| PlanError::Internal(error.to_string()))
}

fn partial_output_agg(agg: &AggExpr, value: &PartialAggregateValue) -> Result<AggExpr, PlanError> {
    Ok(AggExpr {
        func: value.kind.output_func(),
        arg: match value.kind {
            PartialAggKind::Count => None,
            _ => agg.arg.clone(),
        },
        distinct: value.kind == PartialAggKind::CountDistinct,
        name: value.field.name.clone(),
        data_type: arrow_data_type(&value.field.data_type)?,
        partial_role: Some(PartialAggregateRole::Output(value.kind)),
    })
}

fn next_value<'envelope>(
    values: &mut std::slice::Iter<'envelope, PartialAggregateValue>,
    expected: PartialAggKind,
) -> Result<&'envelope PartialAggregateValue, PlanError> {
    let value = values.next().ok_or_else(|| {
        PlanError::Internal(format!(
            "partial aggregate envelope is missing {expected:?}"
        ))
    })?;
    if value.kind != expected {
        return Err(PlanError::Internal(format!(
            "partial aggregate envelope expected {expected:?}, found {:?}",
            value.kind
        )));
    }
    Ok(value)
}
