//! Optional wire mirror for bound expressions.

use std::convert::TryFrom;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::{BinaryOp, Expr, Scalar};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireDataType(Vec<u8>);

impl TryFrom<&DataType> for WireDataType {
    type Error = arrow::error::ArrowError;

    fn try_from(value: &DataType) -> Result<Self, Self::Error> {
        let schema = Schema::new(vec![Field::new("", value.clone(), true)]);
        let mut buffer = Vec::new();
        let mut writer = StreamWriter::try_new(&mut buffer, &schema)?;
        writer.finish()?;
        Ok(Self(buffer))
    }
}

impl TryFrom<WireDataType> for DataType {
    type Error = arrow::error::ArrowError;

    fn try_from(value: WireDataType) -> Result<Self, Self::Error> {
        let reader = StreamReader::try_new(std::io::Cursor::new(value.0), None)?;
        Ok(reader.schema().field(0).data_type().clone())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WireScalar {
    Null(WireDataType),
    Int64(i64),
    Float64(f64),
    Decimal(String, u8, i8),
    Utf8(String),
    Boolean(bool),
    Date32(i32),
    IntervalDayTime {
        days: i32,
        milliseconds: i32,
    },
    IntervalMonthDayNano {
        months: i32,
        days: i32,
        nanoseconds: i64,
    },
}

impl TryFrom<&Scalar> for WireScalar {
    type Error = arrow::error::ArrowError;

    fn try_from(value: &Scalar) -> Result<Self, Self::Error> {
        Ok(match value {
            Scalar::Null(data_type) => Self::Null(WireDataType::try_from(data_type)?),
            Scalar::Int64(value) => Self::Int64(*value),
            Scalar::Float64(value) => Self::Float64(*value),
            Scalar::Decimal(value, precision, scale) => {
                Self::Decimal(value.to_string(), *precision, *scale)
            }
            Scalar::Utf8(value) => Self::Utf8(value.clone()),
            Scalar::Boolean(value) => Self::Boolean(*value),
            Scalar::Date32(value) => Self::Date32(*value),
            Scalar::IntervalDayTime(value) => Self::IntervalDayTime {
                days: value.days,
                milliseconds: value.milliseconds,
            },
            Scalar::IntervalMonthDayNano(value) => Self::IntervalMonthDayNano {
                months: value.months,
                days: value.days,
                nanoseconds: value.nanoseconds,
            },
        })
    }
}

impl TryFrom<WireScalar> for Scalar {
    type Error = arrow::error::ArrowError;

    fn try_from(value: WireScalar) -> Result<Self, Self::Error> {
        Ok(match value {
            WireScalar::Null(data_type) => Scalar::Null(DataType::try_from(data_type)?),
            WireScalar::Int64(value) => Scalar::Int64(value),
            WireScalar::Float64(value) => Scalar::Float64(value),
            WireScalar::Decimal(value, precision, scale) => Scalar::Decimal(
                value.parse().map_err(|source| {
                    arrow::error::ArrowError::InvalidArgumentError(format!(
                        "invalid decimal wire value {value}: {source}"
                    ))
                })?,
                precision,
                scale,
            ),
            WireScalar::Utf8(value) => Scalar::Utf8(value),
            WireScalar::Boolean(value) => Scalar::Boolean(value),
            WireScalar::Date32(value) => Scalar::Date32(value),
            WireScalar::IntervalDayTime { days, milliseconds } => {
                Scalar::IntervalDayTime(arrow_buffer::IntervalDayTime { days, milliseconds })
            }
            WireScalar::IntervalMonthDayNano {
                months,
                days,
                nanoseconds,
            } => Scalar::IntervalMonthDayNano(arrow_buffer::IntervalMonthDayNano {
                months,
                days,
                nanoseconds,
            }),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WireExpr {
    Column {
        index: usize,
        name: String,
        data_type: WireDataType,
    },
    Literal {
        value: WireScalar,
        data_type: WireDataType,
    },
    Cast {
        expr: Box<WireExpr>,
        to: WireDataType,
    },
    Not {
        expr: Box<WireExpr>,
    },
    Neg {
        expr: Box<WireExpr>,
        data_type: WireDataType,
    },
    IsNull {
        expr: Box<WireExpr>,
        negated: bool,
    },
    Binary {
        op: BinaryOp,
        left: Box<WireExpr>,
        right: Box<WireExpr>,
        data_type: WireDataType,
    },
    Like {
        expr: Box<WireExpr>,
        pattern: Box<WireExpr>,
        negated: bool,
    },
    Case {
        when_thens: Vec<(WireExpr, WireExpr)>,
        else_expr: Option<Box<WireExpr>>,
    },
    Extract {
        unit: crate::ExtractUnit,
        expr: Box<WireExpr>,
        data_type: WireDataType,
    },
    Substr {
        expr: Box<WireExpr>,
        start: Box<WireExpr>,
        length: Option<Box<WireExpr>>,
        data_type: WireDataType,
    },
}

impl TryFrom<&Expr> for WireExpr {
    type Error = arrow::error::ArrowError;

    fn try_from(value: &Expr) -> Result<Self, Self::Error> {
        if matches!(
            value,
            Expr::Subquery { .. } | Expr::ScalarSubquery { .. } | Expr::InSubquery { .. }
        ) {
            return Err(arrow::error::ArrowError::InvalidArgumentError(
                "subquery expressions cannot cross the wire".to_string(),
            ));
        }
        Ok(match value {
            Expr::Column {
                index,
                name,
                data_type,
            } => Self::Column {
                index: *index,
                name: name.to_string(),
                data_type: WireDataType::try_from(data_type)?,
            },
            Expr::Literal { value, data_type } => Self::Literal {
                value: WireScalar::try_from(value)?,
                data_type: WireDataType::try_from(data_type)?,
            },
            Expr::Cast { expr, to } => Self::Cast {
                expr: Box::new(WireExpr::try_from(expr.as_ref())?),
                to: WireDataType::try_from(to)?,
            },
            Expr::Not { expr } => Self::Not {
                expr: Box::new(WireExpr::try_from(expr.as_ref())?),
            },
            Expr::Neg { expr, data_type } => Self::Neg {
                expr: Box::new(WireExpr::try_from(expr.as_ref())?),
                data_type: WireDataType::try_from(data_type)?,
            },
            Expr::IsNull { expr, negated } => Self::IsNull {
                expr: Box::new(WireExpr::try_from(expr.as_ref())?),
                negated: *negated,
            },
            Expr::Binary {
                op,
                left,
                right,
                data_type,
            } => Self::Binary {
                op: *op,
                left: Box::new(WireExpr::try_from(left.as_ref())?),
                right: Box::new(WireExpr::try_from(right.as_ref())?),
                data_type: WireDataType::try_from(data_type)?,
            },
            Expr::Like {
                expr,
                pattern,
                negated,
            } => Self::Like {
                expr: Box::new(WireExpr::try_from(expr.as_ref())?),
                pattern: Box::new(WireExpr::try_from(pattern.as_ref())?),
                negated: *negated,
            },
            Expr::Case {
                when_thens,
                else_expr,
            } => Self::Case {
                when_thens: when_thens
                    .iter()
                    .map(|(when, then)| Ok((WireExpr::try_from(when)?, WireExpr::try_from(then)?)))
                    .collect::<Result<_, Self::Error>>()?,
                else_expr: else_expr
                    .as_ref()
                    .map(|expr| WireExpr::try_from(expr.as_ref()))
                    .transpose()?
                    .map(Box::new),
            },
            Expr::Extract {
                unit,
                expr,
                data_type,
            } => Self::Extract {
                unit: *unit,
                expr: Box::new(WireExpr::try_from(expr.as_ref())?),
                data_type: WireDataType::try_from(data_type)?,
            },
            Expr::Substr {
                expr,
                start,
                length,
                data_type,
            } => Self::Substr {
                expr: Box::new(WireExpr::try_from(expr.as_ref())?),
                start: Box::new(WireExpr::try_from(start.as_ref())?),
                length: length
                    .as_ref()
                    .map(|length| WireExpr::try_from(length.as_ref()))
                    .transpose()?
                    .map(Box::new),
                data_type: WireDataType::try_from(data_type)?,
            },
            Expr::Subquery { .. } => unreachable!("checked before expression traversal"),
            Expr::ScalarSubquery { .. } | Expr::InSubquery { .. } => {
                unreachable!("checked before expression traversal")
            }
        })
    }
}

impl TryFrom<WireExpr> for Expr {
    type Error = arrow::error::ArrowError;

    fn try_from(value: WireExpr) -> Result<Self, Self::Error> {
        Ok(match value {
            WireExpr::Column {
                index,
                name,
                data_type,
            } => Self::Column {
                index,
                name: Arc::from(name.as_str()),
                data_type: DataType::try_from(data_type)?,
            },
            WireExpr::Literal { value, data_type } => Self::Literal {
                value: Scalar::try_from(value)?,
                data_type: DataType::try_from(data_type)?,
            },
            WireExpr::Cast { expr, to } => Self::Cast {
                expr: Box::new(Expr::try_from(*expr)?),
                to: DataType::try_from(to)?,
            },
            WireExpr::Not { expr } => Self::Not {
                expr: Box::new(Expr::try_from(*expr)?),
            },
            WireExpr::Neg { expr, data_type } => Self::Neg {
                expr: Box::new(Expr::try_from(*expr)?),
                data_type: DataType::try_from(data_type)?,
            },
            WireExpr::IsNull { expr, negated } => Self::IsNull {
                expr: Box::new(Expr::try_from(*expr)?),
                negated,
            },
            WireExpr::Binary {
                op,
                left,
                right,
                data_type,
            } => Self::Binary {
                op,
                left: Box::new(Expr::try_from(*left)?),
                right: Box::new(Expr::try_from(*right)?),
                data_type: DataType::try_from(data_type)?,
            },
            WireExpr::Like {
                expr,
                pattern,
                negated,
            } => Self::Like {
                expr: Box::new(Expr::try_from(*expr)?),
                pattern: Box::new(Expr::try_from(*pattern)?),
                negated,
            },
            WireExpr::Case {
                when_thens,
                else_expr,
            } => Self::Case {
                when_thens: when_thens
                    .into_iter()
                    .map(|(when, then)| Ok((Expr::try_from(when)?, Expr::try_from(then)?)))
                    .collect::<Result<_, Self::Error>>()?,
                else_expr: else_expr
                    .map(|expr| Expr::try_from(*expr))
                    .transpose()?
                    .map(Box::new),
            },
            WireExpr::Extract {
                unit,
                expr,
                data_type,
            } => Self::Extract {
                unit,
                expr: Box::new(Expr::try_from(*expr)?),
                data_type: DataType::try_from(data_type)?,
            },
            WireExpr::Substr {
                expr,
                start,
                length,
                data_type,
            } => Self::Substr {
                expr: Box::new(Expr::try_from(*expr)?),
                start: Box::new(Expr::try_from(*start)?),
                length: length
                    .map(|length| Expr::try_from(*length))
                    .transpose()?
                    .map(Box::new),
                data_type: DataType::try_from(data_type)?,
            },
        })
    }
}

impl Serialize for BinaryOp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.symbol())
    }
}

impl<'de> Deserialize<'de> for BinaryOp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let symbol = String::deserialize(deserializer)?;
        Self::all_symbols()
            .into_iter()
            .find(|(wire, _)| wire == &symbol)
            .map(|(_, op)| op)
            .ok_or_else(|| D::Error::custom(format!("unknown binary operator: {symbol}")))
    }
}

impl BinaryOp {
    fn all_symbols() -> Vec<(&'static str, Self)> {
        use BinaryOp::*;
        vec![
            ("+", Add),
            ("-", Sub),
            ("*", Mul),
            ("/", Div),
            ("=", Eq),
            ("<>", NotEq),
            ("<", Lt),
            ("<=", LtEq),
            (">", Gt),
            (">=", GtEq),
            ("AND", And),
            ("OR", Or),
        ]
    }
}
