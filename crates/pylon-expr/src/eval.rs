//! 对一个 Morsel（RecordBatch）求绑定表达式。全部走 arrow kernel，不在执行路径上
//! 自写算术——计划期的类型裁决（coerce）与这里的运行期行为因此同源。

use std::sync::Arc;

use arrow::array::Array;
use arrow::array::ArrayRef;
use arrow::array::BooleanArray;
use arrow::array::Date32Array;
use arrow::array::Decimal128Array;
use arrow::array::Float64Array;
use arrow::array::Int64Array;
use arrow::array::IntervalDayTimeArray;
use arrow::array::IntervalMonthDayNanoArray;
use arrow::array::RecordBatch;
use arrow::array::StringArray;
use arrow::compute::cast;
use arrow::compute::concat;
use arrow::compute::kernels::boolean;
use arrow::compute::kernels::cmp;
use arrow::compute::kernels::numeric;
use arrow::datatypes::{DataType, Schema};
use arrow::row::{RowConverter, SortField};

use crate::{BinaryOp, Expr, ExprError, Scalar};

/// 对一个 Morsel 逐行求值，返回等长数组。
pub fn eval(expr: &Expr, morsel: &RecordBatch) -> Result<ArrayRef, ExprError> {
    eval_in(expr, morsel, morsel.schema_ref())
}

/// 按 `schema` 解释列索引，再对等长 Morsel 求值。
pub fn eval_with_schema(expr: &Expr, morsel: &RecordBatch) -> Result<ArrayRef, ExprError> {
    eval_in(expr, morsel, morsel.schema_ref())
}

fn eval_in(expr: &Expr, morsel: &RecordBatch, schema: &Schema) -> Result<ArrayRef, ExprError> {
    match expr {
        Expr::Column { index, name, .. } => {
            if schema.fields().get(*index).is_none() {
                return Err(ExprError(format!(
                    "column {name} (index {index}) not in morsel"
                )));
            }
            Ok(Arc::clone(morsel.column(*index)))
        }

        Expr::Literal { value, .. } => Ok(literal_array(value, morsel.num_rows())),

        Expr::Cast { expr, to } => {
            let value = eval_in(expr, morsel, schema)?;
            cast(&value, to).map_err(|e| ExprError(format!("cast to {to}: {e}")))
        }

        Expr::Not { expr } => {
            let value = eval_in(expr, morsel, schema)?;
            let bools = value
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    ExprError(format!("NOT expects BOOLEAN, got {}", value.data_type()))
                })?;
            Ok(Arc::new(boolean::not(bools)?))
        }

        Expr::Neg { expr, .. } => {
            let value = eval_in(expr, morsel, schema)?;
            numeric::neg(&value).map_err(|e| ExprError(format!("negate: {e}")))
        }

        Expr::IsNull { expr, negated } => {
            let value = eval_in(expr, morsel, schema)?;
            let out = if *negated {
                boolean::is_not_null(value.as_ref())?
            } else {
                boolean::is_null(value.as_ref())?
            };
            Ok(Arc::new(out))
        }

        Expr::Binary {
            op, left, right, ..
        } => {
            let l = eval_in(left, morsel, schema)?;
            let r = eval_in(right, morsel, schema)?;
            binary_op(*op, l.as_ref(), r.as_ref())
        }

        Expr::Like {
            expr,
            pattern,
            negated,
        } => {
            let value = eval_in(expr, morsel, schema)?;
            let pat = eval_in(pattern, morsel, schema)?;
            let matched = arrow::compute::kernels::comparison::like(&value, &pat)
                .map_err(|e| ExprError(format!("LIKE: {e}")))?;
            if *negated {
                Ok(Arc::new(boolean::not(&matched)?))
            } else {
                Ok(Arc::new(matched))
            }
        }

        Expr::Case {
            when_thens,
            else_expr,
        } => {
            if morsel.num_rows() == 0 {
                let empty = match when_thens.first().map(|(_, result)| result) {
                    Some(result) => eval_in(result, morsel, schema)?,
                    None => Arc::new(arrow::array::new_null_array(
                        &when_thens
                            .first()
                            .map_or(DataType::Null, |(_, result)| result.data_type()),
                        0,
                    )),
                };
                return Ok(empty.slice(0, 0));
            }
            let mut columns: Vec<Option<ArrayRef>> = vec![None; morsel.num_rows()];
            let mut remaining: Vec<usize> = (0..morsel.num_rows()).collect();
            for (cond, result) in when_thens {
                if remaining.is_empty() {
                    break;
                }
                let mask = eval_in(cond, morsel, schema)?;
                let mask = mask
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        ExprError(format!(
                            "CASE WHEN expects BOOLEAN, got {}",
                            mask.data_type()
                        ))
                    })?;
                let result_values = eval_in(result, morsel, schema)?;
                for &row in &remaining {
                    if !mask.is_null(row) && mask.value(row) {
                        let sliced = result_values.slice(row, 1);
                        columns[row] = Some(Arc::clone(&sliced));
                    }
                }
                remaining.retain(|&row| mask.is_null(row) || !mask.value(row));
            }
            let mut fallback: Option<ArrayRef> = None;
            if let Some(else_e) = else_expr
                && !remaining.is_empty()
            {
                fallback = Some(eval_in(else_e, morsel, schema)?);
            }
            let result_type = columns
                .iter()
                .flatten()
                .next()
                .map(|a| a.data_type().clone())
                .or_else(|| fallback.as_ref().map(|a| a.data_type().clone()))
                .unwrap_or(DataType::Null);
            let mut data = Vec::with_capacity(morsel.num_rows());
            let fallback_ref = fallback.as_ref();
            for (row, selected) in columns.into_iter().enumerate() {
                if let Some(selected) = selected {
                    data.push(selected);
                } else {
                    let sliced = if let Some(fb) = fallback_ref {
                        fb.slice(row, 1)
                    } else {
                        arrow::array::new_null_array(&result_type, 1)
                    };
                    data.push(Arc::clone(&sliced));
                }
            }
            let refs: Vec<&dyn arrow::array::Array> = data
                .iter()
                .map(|a| a.as_ref() as &dyn arrow::array::Array)
                .collect();
            concat(&refs).map_err(|e| ExprError(format!("CASE: {e}")))
        }
        Expr::Subquery { value } => Ok(Arc::new(BooleanArray::from(vec![
            value.get();
            morsel.num_rows()
        ]))),
        Expr::Extract {
            unit,
            expr,
            data_type,
        } => {
            let value = eval_in(expr, morsel, schema)?;
            extract_values(unit, &value, data_type)
        }
        Expr::Substr {
            expr,
            start,
            length,
            data_type,
        } => {
            let value = eval_in(expr, morsel, schema)?;
            let start = eval_in(start, morsel, schema)?;
            let length = length
                .as_ref()
                .map(|length| eval_in(length, morsel, schema))
                .transpose()?;
            substr_values(&value, &start, length.as_ref(), data_type)
        }
        Expr::ScalarSubquery { value, data_type } => {
            let scalar = value.get().unwrap_or(Scalar::Null(data_type.clone()));
            Ok(literal_array(&scalar, morsel.num_rows()))
        }
        Expr::InSubquery {
            expr,
            value,
            negated,
        } => {
            let mut left = eval_in(expr, morsel, schema)?;
            let list = value
                .get()
                .ok_or_else(|| ExprError("IN subquery result was not materialized".into()))?;
            if left.data_type() != list.data_type() {
                left = cast(&left, list.data_type()).map_err(|error| {
                    ExprError(format!(
                        "IN: cannot compare {} with {}: {error}",
                        left.data_type(),
                        list.data_type()
                    ))
                })?;
            }
            let converter = RowConverter::new(vec![SortField::new(list.data_type().clone())])
                .map_err(|error| ExprError(format!("IN: {error}")))?;
            let list_rows = converter
                .convert_columns(std::slice::from_ref(&list))
                .map_err(|error| ExprError(format!("IN: {error}")))?;
            let left_rows = converter
                .convert_columns(std::slice::from_ref(&left))
                .map_err(|error| ExprError(format!("IN: {error}")))?;
            let mut members = std::collections::HashSet::with_capacity(list.len());
            let mut saw_null = false;
            for row in 0..list.len() {
                if list.is_null(row) {
                    saw_null = true;
                } else {
                    members.insert(list_rows.row(row).data().to_vec());
                }
            }
            let mut results = Vec::with_capacity(morsel.num_rows());
            for row in 0..morsel.num_rows() {
                if left.is_null(row) {
                    results.push(None);
                    continue;
                }
                let matched = members.contains(left_rows.row(row).data());
                let result = if matched {
                    Some(true)
                } else if saw_null {
                    None
                } else {
                    Some(false)
                };
                results.push(if *negated {
                    result.map(|value| !value)
                } else {
                    result
                });
            }
            Ok(Arc::new(BooleanArray::from(results)))
        }
    }
}

#[allow(clippy::result_large_err)]
fn extract_values(
    unit: &crate::ExtractUnit,
    value: &ArrayRef,
    output_type: &DataType,
) -> Result<ArrayRef, ExprError> {
    if value.data_type() != &DataType::Date32 {
        return Err(ExprError(format!(
            "EXTRACT expects DATE, got {}",
            value.data_type()
        )));
    }
    if output_type != &DataType::Int64 {
        return Err(ExprError("EXTRACT must output Int64".into()));
    }
    let dates = value
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or_else(|| ExprError("EXTRACT input is not a DATE32 array".into()))?;
    Ok(Arc::new(Int64Array::from_iter(dates.iter().map(|days| {
        days.map(|days| {
            let (year, month, day) = days_to_ymd(days);
            match unit {
                crate::ExtractUnit::Year => i64::from(year),
                crate::ExtractUnit::Month => i64::from(month),
                crate::ExtractUnit::Day => i64::from(day),
                crate::ExtractUnit::Hour
                | crate::ExtractUnit::Minute
                | crate::ExtractUnit::Second => 0,
            }
        })
    }))))
}

#[allow(clippy::result_large_err)]
fn substr_values(
    value: &ArrayRef,
    start: &ArrayRef,
    length: Option<&ArrayRef>,
    output_type: &DataType,
) -> Result<ArrayRef, ExprError> {
    if value.data_type() != &DataType::Utf8 {
        return Err(ExprError(format!(
            "SUBSTR expects VARCHAR, got {}",
            value.data_type()
        )));
    }
    if output_type != &DataType::Utf8 {
        return Err(ExprError("SUBSTR must output VARCHAR".into()));
    }
    let strings = value
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| ExprError("SUBSTR input is not a VARCHAR array".into()))?;
    let starts = as_int64(start, "SUBSTR start")?;
    let lengths = length
        .map(|array| as_int64(array, "SUBSTR length"))
        .transpose()?;
    Ok(Arc::new(StringArray::from_iter(
        strings.iter().enumerate().map(|(row, value)| {
            let start_value = starts.value(row);
            let length_value = lengths.map(|lengths| lengths.value(row));
            value.map(|text| {
                let chars: Vec<char> = text.chars().collect();
                let start_index = (start_value.saturating_sub(1).max(0)) as usize;
                let end_index = match length_value {
                    Some(length_value) if length_value <= 0 => start_index,
                    Some(length_value) => chars
                        .len()
                        .min(start_index + length_value.min(chars.len() as i64) as usize),
                    None => chars.len(),
                };
                chars
                    .get(start_index..end_index)
                    .unwrap_or(&[])
                    .iter()
                    .collect::<String>()
            })
        }),
    )))
}

fn as_int64<'a>(array: &'a ArrayRef, context: &'static str) -> Result<&'a Int64Array, ExprError> {
    array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| ExprError(format!("{context} expects Int64")))
}

fn days_to_ymd(days: i32) -> (i32, i32, i32) {
    let z = i64::from(days) + 719_468;
    let era = if z >= 0 {
        z / 146_097
    } else {
        (z - 146_096) / 146_097
    };
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_period = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_period + 2) / 5 + 1;
    let month = if month_period < 10 {
        month_period + 3
    } else {
        month_period - 9
    };
    let year = if month <= 2 { year + 1 } else { year };
    (year as i32, month as i32, day as i32)
}

fn binary_op(op: BinaryOp, l: &dyn Array, r: &dyn Array) -> Result<ArrayRef, ExprError> {
    let err = |e: arrow::error::ArrowError| ExprError(format!("{}: {e}", op.symbol()));
    match op {
        BinaryOp::And => {
            let l = as_boolean(l)?;
            let r = as_boolean(r)?;
            Ok(Arc::new(boolean::and_kleene(l, r)?))
        }
        BinaryOp::Or => {
            let l = as_boolean(l)?;
            let r = as_boolean(r)?;
            Ok(Arc::new(boolean::or_kleene(l, r)?))
        }
        BinaryOp::Eq => Ok(Arc::new(cmp::eq(&l, &r)?)),
        BinaryOp::NotEq => Ok(Arc::new(cmp::neq(&l, &r)?)),
        BinaryOp::Lt => Ok(Arc::new(cmp::lt(&l, &r)?)),
        BinaryOp::LtEq => Ok(Arc::new(cmp::lt_eq(&l, &r)?)),
        BinaryOp::Gt => Ok(Arc::new(cmp::gt(&l, &r)?)),
        BinaryOp::GtEq => Ok(Arc::new(cmp::gt_eq(&l, &r)?)),
        BinaryOp::Add => numeric::add(&l, &r).map_err(err),
        BinaryOp::Sub => numeric::sub(&l, &r).map_err(err),
        BinaryOp::Mul => numeric::mul(&l, &r).map_err(err),
        BinaryOp::Div => numeric::div(&l, &r).map_err(err),
    }
}

fn as_boolean(a: &dyn Array) -> Result<&BooleanArray, ExprError> {
    a.as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| ExprError(format!("expects BOOLEAN, got {}", a.data_type())))
}

fn literal_array(value: &Scalar, len: usize) -> ArrayRef {
    match value {
        Scalar::Null(t) => arrow::array::new_null_array(t, len),
        Scalar::Int64(v) => Arc::new(Int64Array::from(vec![*v; len])),
        Scalar::Float64(v) => Arc::new(Float64Array::from(vec![*v; len])),
        Scalar::Utf8(v) => Arc::new(StringArray::from(vec![Some(v.as_str()); len])),
        Scalar::Boolean(v) => Arc::new(BooleanArray::from(vec![*v; len])),
        Scalar::Date32(v) => Arc::new(Date32Array::from(vec![*v; len])),
        Scalar::IntervalDayTime(v) => Arc::new(IntervalDayTimeArray::from(vec![*v; len])),
        Scalar::IntervalMonthDayNano(v) => Arc::new(IntervalMonthDayNanoArray::from(vec![*v; len])),
        Scalar::Decimal(v, p, s) => Arc::new(
            Decimal128Array::from(vec![*v; len])
                .with_precision_and_scale(*p, *s)
                .expect("literal precision/scale valid by construction"),
        ),
    }
}

/// 从单元素数组取出标量（折叠用）。null 元素归一为 typed null。
pub fn scalar_at(array: &dyn Array, index: usize) -> Scalar {
    use arrow::datatypes::IntervalUnit;
    let null_of = |t: DataType| Scalar::Null(t.clone());
    match array.data_type() {
        DataType::Null => Scalar::Null(DataType::Null),
        DataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            if a.is_null(index) {
                null_of(DataType::Boolean)
            } else {
                Scalar::Boolean(a.value(index))
            }
        }
        DataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            if a.is_null(index) {
                null_of(DataType::Int64)
            } else {
                Scalar::Int64(a.value(index))
            }
        }
        DataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            if a.is_null(index) {
                null_of(DataType::Float64)
            } else {
                Scalar::Float64(a.value(index))
            }
        }
        DataType::Date32 => {
            let a = array.as_any().downcast_ref::<Date32Array>().unwrap();
            if a.is_null(index) {
                null_of(DataType::Date32)
            } else {
                Scalar::Date32(a.value(index))
            }
        }
        DataType::Decimal128(p, s) => {
            let a = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let t = DataType::Decimal128(*p, *s);
            if a.is_null(index) {
                null_of(t)
            } else {
                Scalar::Decimal(a.value(index), *p, *s)
            }
        }
        DataType::Utf8 => {
            let a = array.as_any().downcast_ref::<StringArray>().unwrap();
            if a.is_null(index) {
                null_of(DataType::Utf8)
            } else {
                Scalar::Utf8(a.value(index).to_string())
            }
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let a = array
                .as_any()
                .downcast_ref::<IntervalDayTimeArray>()
                .unwrap();
            if a.is_null(index) {
                null_of(array.data_type().clone())
            } else {
                Scalar::IntervalDayTime(a.value(index))
            }
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let a = array
                .as_any()
                .downcast_ref::<IntervalMonthDayNanoArray>()
                .unwrap();
            if a.is_null(index) {
                null_of(array.data_type().clone())
            } else {
                Scalar::IntervalMonthDayNano(a.value(index))
            }
        }
        t => Scalar::Null(t.clone()),
    }
}
