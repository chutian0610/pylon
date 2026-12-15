//! Morsel-driven push 执行器（ADR-0002 / ADR-0006）。
//!
//! [`PipelineDriver`] 驱动一条 [`Pipeline`]：
//!
//! ```text
//!  tokio IO 任务（每个 ScanSplit 一个）─ 打开 Morsel 流 ─▶ 有界队列 ─▶ 专用计算线程 × N
//!                                                                                │ 认领 Morsel
//!                                                                                ▼
//!                                                                    ops（Project …）→ Sink（LIMIT）
//! ```
//!
//! - IO 侧：tokio 任务打开 TableFormat 给出的 [`ScanSplit`](pylon_table::ScanSplit) 并
//!   预取 Morsel；队列满时在 `send().await` 处让出，背压由此传导到 IO 侧。
//! - 有界队列：IO → 计算的唯一边界（ADR-0006 的核心契约）。
//! - 计算侧：固定数量的专用 std 线程从队列认领 Morsel，沿算子序列推送到 Sink；算子内无 await。
//! - Sink：收集结果并执行 LIMIT；达到上限后置停止标志，IO 与计算两侧提前终止。
//! - Morsel 目标大小为行数与字节双目标（`morsel_rows` / `morsel_bytes`），超目标的
//!   Morsel 会被切成多个再入队。

mod pipeline;
mod source;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use arrow::array::RecordBatch;
use arrow::array::{Array, ArrayRef, BooleanArray};
use arrow::compute::concat;
use arrow::compute::concat_batches;
use arrow::compute::interleave;
use arrow::compute::lexsort_to_indices;
use arrow::compute::take_record_batch;
use arrow::datatypes::SchemaRef;
use arrow::datatypes::{DataType, Schema};
use arrow::row::{RowConverter, SortField};
use async_channel::Receiver;
use pylon_expr::{BinaryOp, Expr, Scalar, scalar_at};
use pylon_plan::{AggExpr, JoinSpec, Operator, Pipeline};
use pylon_sql::{AggFunc, Direction};

use pipeline::Sink;

/// 一条 Pipeline 的驱动器：持有并行度与 Morsel 目标等执行配置。
#[derive(Debug, Clone)]
pub struct PipelineDriver {
    /// 专用计算线程数，默认 = 可用并行度。
    pub compute_threads: usize,
    /// tokio IO 线程数，默认 = min(可用并行度, 4)。
    pub io_threads: usize,
    /// Morsel 目标行数。
    pub morsel_rows: usize,
    /// Morsel 目标字节数（估算值，超出则按行切片）。
    pub morsel_bytes: usize,
    /// IO → 计算 有界队列容量（以 Morsel 计）。
    pub queue_depth: usize,
}

impl Default for PipelineDriver {
    fn default() -> Self {
        let cores = thread::available_parallelism().map_or(1, |n| n.get());
        Self {
            compute_threads: cores,
            io_threads: cores.clamp(1, 4),
            morsel_rows: 8192,
            morsel_bytes: 4 << 20,
            queue_depth: cores * 2,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExecError {
    #[error("failed to read {split}: {source}")]
    Scan {
        split: String,
        #[source]
        source: pylon_table::TableError,
    },
    #[error("operator failed: {0}")]
    Operator(String),
    #[error("internal executor error: {0}")]
    Internal(String),
}

/// 首个错误的落点；任一侧出错即置 `stop`，两侧据此退出。
type Failure = Arc<Mutex<Option<ExecError>>>;

fn record_failure(failure: &Failure, stop: &AtomicBool, err: ExecError) {
    failure
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert(err);
    stop.store(true, Ordering::Release);
}

#[derive(Clone)]
pub(crate) struct State {
    aggregate: Option<Arc<HashAggregateState>>,
    join: Option<Arc<HashJoinState>>,
}

impl State {
    pub(crate) fn new(pipeline: &Pipeline, join: Option<Arc<HashJoinState>>) -> Self {
        Self {
            aggregate: pipeline
                .aggregate
                .as_ref()
                .filter(|_| pipeline.pre_aggregate.is_none())
                .map(|spec| Arc::new(HashAggregateState::new(spec))),
            join,
        }
    }

    pub(crate) fn is_barrier(&self) -> bool {
        self.aggregate.is_some()
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn push(&self, morsel: &RecordBatch) -> Result<(), ExecError> {
        if let Some(aggregate) = &self.aggregate {
            aggregate.update(morsel)?;
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn join_probe(&self, morsel: &RecordBatch) -> Result<RecordBatch, ExecError> {
        let join = self
            .join
            .as_ref()
            .ok_or_else(|| ExecError::Internal("join state missing for join pipeline".into()))?;
        let joined = join.probe(morsel)?;
        Ok(joined)
    }

    pub(crate) fn take_aggregate(&self) -> Option<HashAggregateState> {
        self.aggregate
            .as_ref()
            .map(|state| state.snapshot_for_finalize())
    }
}

type JoinTable = HashMap<Vec<u8>, Vec<(usize, usize)>>;

pub(crate) struct HashJoinState {
    spec: JoinSpec,
    converter: RowConverter,
    build_batches: Vec<RecordBatch>,
    table: JoinTable,
    matched_builds: Mutex<Vec<bool>>,
}

impl HashJoinState {
    #[allow(clippy::result_large_err)]
    fn new(
        spec: &JoinSpec,
        build_schema: SchemaRef,
        build_batches: Vec<RecordBatch>,
    ) -> Result<Self, ExecError> {
        let converter = RowConverter::new(
            spec.build_keys
                .iter()
                .map(|key| SortField::new(key.data_type()))
                .collect(),
        )
        .map_err(|err| ExecError::Operator(format!("Join build keys: {err}")))?;
        let mut table = JoinTable::new();
        let matched_build_count = build_batches
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>();
        if let Some(batch) = build_batches.first()
            && batch.schema() != build_schema
        {
            return Err(ExecError::Internal(
                "join build batch schema differs from planned build schema".into(),
            ));
        }
        for (batch_index, batch) in build_batches.iter().enumerate() {
            let keys = eval_keys(&spec.build_keys, batch, "Join build key")?;
            let rows = converter
                .convert_columns(&keys)
                .map_err(|err| ExecError::Operator(format!("Join build keys: {err}")))?;
            for row in 0..batch.num_rows() {
                if keys.iter().any(|key| key.is_null(row)) {
                    continue;
                }
                table
                    .entry(rows.row(row).data().to_vec())
                    .or_default()
                    .push((batch_index, row));
            }
        }
        Ok(Self {
            spec: spec.clone(),
            converter,
            build_batches,
            table,
            matched_builds: Mutex::new(vec![false; matched_build_count]),
        })
    }

    #[allow(clippy::result_large_err)]
    fn probe(&self, probe: &RecordBatch) -> Result<RecordBatch, ExecError> {
        if probe.num_rows() == 0 || self.table.is_empty() {
            return self.unmatched_output(probe, &[]);
        }
        let keys = eval_keys(&self.spec.probe_keys, probe, "Join probe key")?;
        let rows = self
            .converter
            .convert_columns(&keys)
            .map_err(|err| ExecError::Operator(format!("Join probe keys: {err}")))?;
        let mut matches = Vec::new();
        for probe_row in 0..probe.num_rows() {
            if keys.iter().any(|key| key.is_null(probe_row)) {
                continue;
            }
            let key = rows.row(probe_row).data().to_vec();
            if let Some(build_rows) = self.table.get(&key) {
                for (build_batch, build_row) in build_rows {
                    matches.push((probe_row, *build_batch, *build_row));
                }
            }
        }
        if matches.is_empty() {
            return self.unmatched_output(probe, &[]);
        }
        let candidate_batch = self.batch_for_matches(probe, &matches)?;
        let mut qualified = Vec::with_capacity(matches.len());
        match self.spec.residual.as_ref() {
            Some(predicate) => {
                let mask = pylon_expr::eval(predicate, &candidate_batch)
                    .map_err(|err| ExecError::Operator(format!("Join residual: {err}")))?;
                let mask = mask
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        ExecError::Operator(format!(
                            "Join residual produced {}, expected BOOLEAN",
                            mask.data_type()
                        ))
                    })?;
                let mut matched_builds = self
                    .matched_builds
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                for (candidate_index, tuple) in matches.iter().enumerate() {
                    if !mask.is_null(candidate_index) && mask.value(candidate_index) {
                        qualified.push(*tuple);
                        let (_, build_batch, build_row) = *tuple;
                        let build_offset = self
                            .build_batches
                            .iter()
                            .take(build_batch)
                            .map(|batch| batch.num_rows())
                            .sum::<usize>();
                        matched_builds[build_offset + build_row] = true;
                    }
                }
            }
            None => {
                let mut matched_builds = self
                    .matched_builds
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                qualified = matches.clone();
                for (_, build_batch, build_row) in matches {
                    let offset = self
                        .build_batches
                        .iter()
                        .take(build_batch)
                        .map(|batch| batch.num_rows())
                        .sum::<usize>();
                    matched_builds[offset + build_row] = true;
                }
            }
        }
        self.unmatched_output(probe, &qualified)
    }

    #[allow(clippy::result_large_err)]
    fn batch_for_matches(
        &self,
        probe: &RecordBatch,
        matches: &[(usize, usize, usize)],
    ) -> Result<RecordBatch, ExecError> {
        if matches.is_empty() {
            return empty_batch(self.spec.schema.clone());
        }
        let probe_width = probe.num_columns();
        let mut columns = Vec::with_capacity(self.spec.schema.fields().len());
        for output_index in 0..self.spec.schema.fields().len() {
            let sources: Vec<&dyn arrow::array::Array> = if output_index < probe_width {
                vec![probe.column(output_index).as_ref()]
            } else {
                let build_index = output_index - probe_width;
                self.build_batches
                    .iter()
                    .map(|batch| batch.column(build_index).as_ref())
                    .collect()
            };
            let indices = matches
                .iter()
                .map(|(probe_row, build_batch, build_row)| {
                    if output_index < probe_width {
                        (0, *probe_row)
                    } else {
                        (*build_batch, *build_row)
                    }
                })
                .collect::<Vec<_>>();
            columns.push(
                interleave(&sources, &indices)
                    .map_err(|err| ExecError::Operator(format!("Join output: {err}")))?,
            );
        }
        RecordBatch::try_new(self.spec.schema.clone(), columns)
            .map_err(|err| ExecError::Operator(format!("Join output: {err}")))
    }

    #[allow(clippy::result_large_err)]
    fn unmatched_output(
        &self,
        probe: &RecordBatch,
        qualified: &[(usize, usize, usize)],
    ) -> Result<RecordBatch, ExecError> {
        let matched = self.batch_for_matches(probe, qualified)?;
        match self.spec.kind {
            pylon_sql::JoinKind::Inner | pylon_sql::JoinKind::Right => Ok(matched),
            pylon_sql::JoinKind::Left => {
                let mut probe_matched = vec![false; probe.num_rows()];
                for (probe_row, _, _) in qualified {
                    probe_matched[*probe_row] = true;
                }
                let missing = (0..probe.num_rows())
                    .filter(|row| !probe_matched[*row])
                    .collect::<Vec<_>>();
                if missing.is_empty() {
                    return Ok(matched);
                }
                let probe_width = probe.num_columns();
                let indices = arrow::array::UInt64Array::from(
                    missing.iter().map(|row| *row as u64).collect::<Vec<_>>(),
                );
                let probe_missing = take_record_batch(probe, &indices)
                    .map_err(|err| ExecError::Operator(format!("Join output: {err}")))?;
                let mut columns = Vec::with_capacity(self.spec.schema.fields().len());
                for output_index in 0..self.spec.schema.fields().len() {
                    if output_index < probe_width {
                        columns.push(probe_missing.column(output_index).clone());
                    } else {
                        let field = self.spec.schema.field(output_index);
                        columns.push(arrow::array::new_null_array(
                            field.data_type(),
                            missing.len(),
                        ));
                    }
                }
                let missing_batch = RecordBatch::try_new(self.spec.schema.clone(), columns)
                    .map_err(|err| ExecError::Operator(format!("Join output: {err}")))?;
                concat_batches(&self.spec.schema, [&matched, &missing_batch])
                    .map_err(|err| ExecError::Operator(format!("Join output: {err}")))
            }
        }
    }

    #[allow(clippy::result_large_err)]
    fn unmatched_build_output(&self) -> Result<RecordBatch, ExecError> {
        let matched = self
            .matched_builds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut missing = Vec::new();
        let mut offset = 0;
        for (batch_index, batch) in self.build_batches.iter().enumerate() {
            for row in 0..batch.num_rows() {
                if !matched[offset + row] {
                    missing.push((usize::MAX, batch_index, row));
                }
            }
            offset += batch.num_rows();
        }
        if missing.is_empty() {
            return empty_batch(self.spec.schema.clone());
        }
        let probe_width = self.spec.schema.fields().len().saturating_sub(
            self.build_batches
                .first()
                .map_or(0, |batch| batch.num_columns()),
        );
        let mut columns = Vec::with_capacity(self.spec.schema.fields().len());
        for output_index in 0..self.spec.schema.fields().len() {
            let column = if output_index < probe_width {
                let null = arrow::array::new_null_array(
                    self.spec.schema.field(output_index).data_type(),
                    missing.len(),
                );
                let indices = missing.iter().map(|_| (0, 0)).collect::<Vec<_>>();
                interleave(&[null.as_ref()], &indices)
                    .map_err(|err| ExecError::Operator(format!("Join output: {err}")))?
            } else {
                let build_index = output_index - probe_width;
                let sources = self
                    .build_batches
                    .iter()
                    .map(|batch| batch.column(build_index).as_ref())
                    .collect::<Vec<_>>();
                let indices = missing
                    .iter()
                    .map(|(_, batch_index, row)| (*batch_index, *row))
                    .collect::<Vec<_>>();
                interleave(&sources, &indices)
                    .map_err(|err| ExecError::Operator(format!("Join output: {err}")))?
            };
            columns.push(column);
        }
        RecordBatch::try_new(self.spec.schema.clone(), columns)
            .map_err(|err| ExecError::Operator(format!("Join output: {err}")))
    }
}

#[allow(clippy::result_large_err)]
fn eval_keys(
    keys: &[Expr],
    batch: &RecordBatch,
    context: &'static str,
) -> Result<Vec<ArrayRef>, ExecError> {
    keys.iter()
        .map(|key| {
            pylon_expr::eval(key, batch)
                .map_err(|err| ExecError::Operator(format!("{context}: {err}")))
        })
        .collect()
}

#[allow(clippy::result_large_err)]
fn empty_batch(schema: SchemaRef) -> Result<RecordBatch, ExecError> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| arrow::array::new_null_array(field.data_type(), 0) as ArrayRef)
        .collect::<Vec<_>>();
    RecordBatch::try_new(schema, columns)
        .map_err(|err| ExecError::Operator(format!("Join output: {err}")))
}

#[derive(Debug, Clone, PartialEq, PartialOrd)]
enum Value {
    Int(i64),
    Float(f64),
    Decimal(i128),
}

impl Value {
    fn from_arrow(
        array: &dyn arrow::array::Array,
        index: usize,
        data_type: &arrow::datatypes::DataType,
    ) -> Option<Self> {
        if array.is_null(index) {
            return None;
        }
        match data_type {
            arrow::datatypes::DataType::Int64 => {
                let array = array.as_any().downcast_ref::<arrow::array::Int64Array>()?;
                Some(Value::Int(array.value(index)))
            }
            arrow::datatypes::DataType::Float64 => {
                let array = array
                    .as_any()
                    .downcast_ref::<arrow::array::Float64Array>()?;
                Some(Value::Float(array.value(index)))
            }
            arrow::datatypes::DataType::Decimal128(_, _) => {
                let array = array
                    .as_any()
                    .downcast_ref::<arrow::array::Decimal128Array>()?;
                Some(Value::Decimal(array.value(index)))
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct AggValue {
    distinct: Option<std::collections::HashSet<Vec<u8>>>,
    count: i64,
    avg_decimal_count: i64,
    sum_i64: i64,
    sum_f64: f64,
    sum_decimal: i128,
    min_max: Option<Value>,
}

pub(crate) struct HashAggregateState {
    arg_types: Vec<arrow::datatypes::DataType>,
    spec: pylon_plan::AggregateSpec,
    groups: Mutex<HashMap<Vec<u8>, Vec<AggValue>>>,
}

#[allow(clippy::result_large_err)]
fn decode_group_keys(
    spec: &pylon_plan::AggregateSpec,
    encoded_keys: &[Vec<u8>],
) -> Result<Vec<ArrayRef>, ExecError> {
    if spec.keys.is_empty() {
        return Ok(Vec::new());
    }
    let converter = RowConverter::new(
        spec.keys
            .iter()
            .map(|key| SortField::new(key.data_type()))
            .collect(),
    )
    .map_err(|err| ExecError::Operator(format!("Aggregate keys: {err}")))?;
    let parser = converter.parser();
    let decoded_rows = encoded_keys
        .iter()
        .map(|key| parser.parse(key))
        .collect::<Vec<_>>();
    let decoded = converter
        .convert_rows(decoded_rows)
        .map_err(|err| ExecError::Operator(format!("Aggregate keys: {err}")))?;
    Ok(decoded)
}

#[allow(clippy::result_large_err)]
fn build_aggregate_arrays(
    spec: &pylon_plan::AggregateSpec,
    values: &[Vec<AggValue>],
) -> Result<Vec<ArrayRef>, ExecError> {
    spec.aggs
        .iter()
        .enumerate()
        .map(|(agg_index, agg)| {
            let values = values
                .iter()
                .map(|value| &value[agg_index])
                .collect::<Vec<_>>();
            build_aggregate_array(agg, &values)
        })
        .collect()
}

#[allow(clippy::result_large_err)]
fn build_aggregate_array(agg: &AggExpr, values: &[&AggValue]) -> Result<ArrayRef, ExecError> {
    match agg.func {
        AggFunc::Count if is_partial_distinct_count(agg) => {
            Ok(Arc::new(arrow::array::BinaryArray::from_iter_values(
                values
                    .iter()
                    .map(|value| encode_distinct_blob(value.distinct.as_ref()))
                    .collect::<Result<Vec<_>, _>>()?,
            )))
        }
        AggFunc::Count => Ok(Arc::new(arrow::array::Int64Array::from(
            values
                .iter()
                .map(|value| {
                    value
                        .distinct
                        .as_ref()
                        .map_or(value.count as usize, std::collections::HashSet::len)
                        as i64
                })
                .collect::<Vec<_>>(),
        ))),
        AggFunc::Sum => match &agg.data_type {
            arrow::datatypes::DataType::Int64 => Ok(Arc::new(arrow::array::Int64Array::from(
                values.iter().map(|value| value.sum_i64).collect::<Vec<_>>(),
            ))),
            arrow::datatypes::DataType::Float64 => Ok(Arc::new(arrow::array::Float64Array::from(
                values.iter().map(|value| value.sum_f64).collect::<Vec<_>>(),
            ))),
            arrow::datatypes::DataType::Decimal128(precision, scale) => {
                let array = arrow::array::Decimal128Array::from(
                    values
                        .iter()
                        .map(|value| value.sum_decimal)
                        .collect::<Vec<_>>(),
                )
                .with_precision_and_scale(*precision, *scale)
                .map_err(|err| ExecError::Operator(format!("Aggregate: {err}")))?;
                Ok(Arc::new(array))
            }
            data_type => Err(ExecError::Operator(format!(
                "Aggregate: unsupported SUM output type {data_type}"
            ))),
        },
        AggFunc::Avg => match &agg.data_type {
            arrow::datatypes::DataType::Float64 => {
                let array = arrow::array::Float64Array::from(
                    values
                        .iter()
                        .map(|value| {
                            if value.count == 0 {
                                f64::NAN
                            } else {
                                value.sum_f64 / value.count as f64
                            }
                        })
                        .collect::<Vec<_>>(),
                );
                Ok(Arc::new(array))
            }
            arrow::datatypes::DataType::Decimal128(precision, scale) => {
                let arg_scale = agg
                    .arg
                    .as_ref()
                    .map_or(Ok(0), |arg| decimal_scale(&arg.data_type()))?;
                let mut overflow = None;
                let array = arrow::array::Decimal128Array::from(
                    values
                        .iter()
                        .map(|value| {
                            if value.avg_decimal_count == 0 {
                                None
                            } else {
                                match scale_decimal(value.sum_decimal, arg_scale, *scale, "AVG") {
                                    Ok(scaled) => {
                                        scaled.checked_div(i128::from(value.avg_decimal_count))
                                    }
                                    Err(err) => {
                                        overflow = Some(err);
                                        None
                                    }
                                }
                            }
                        })
                        .collect::<Vec<_>>(),
                )
                .with_precision_and_scale(*precision, *scale)
                .map_err(|err| ExecError::Operator(format!("Aggregate: {err}")))?;
                if let Some(err) = overflow {
                    return Err(err);
                }
                Ok(Arc::new(array))
            }
            data_type => Err(ExecError::Operator(format!(
                "Aggregate: unsupported AVG output type {data_type}"
            ))),
        },
        AggFunc::Min | AggFunc::Max => {
            let arg_type = agg
                .arg
                .as_ref()
                .map_or(arrow::datatypes::DataType::Null, |arg| arg.data_type());
            let int_values = values
                .iter()
                .map(|value| match value.min_max {
                    Some(Value::Int(value)) => Some(value),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let float_values = values
                .iter()
                .map(|value| match value.min_max {
                    Some(Value::Float(value)) => Some(value),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let decimal_values = values
                .iter()
                .map(|value| match value.min_max {
                    Some(Value::Decimal(value)) => Some(value),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let output_type = agg.data_type.clone();
            match (arg_type, output_type) {
                (arrow::datatypes::DataType::Int64, arrow::datatypes::DataType::Int64) => {
                    Ok(Arc::new(arrow::array::Int64Array::from(int_values)))
                }
                (arrow::datatypes::DataType::Float64, arrow::datatypes::DataType::Float64) => {
                    Ok(Arc::new(arrow::array::Float64Array::from(float_values)))
                }
                (
                    arrow::datatypes::DataType::Decimal128(arg_precision, arg_scale),
                    arrow::datatypes::DataType::Decimal128(precision, scale),
                ) => {
                    let raw = decimal_values
                        .into_iter()
                        .map(|value| value.unwrap_or(0))
                        .collect::<Vec<_>>();
                    let array = arrow::array::Decimal128Array::from(raw)
                        .with_precision_and_scale(precision, scale)
                        .map_err(|err| ExecError::Operator(format!("Aggregate: {err}")))?;
                    let _ = (arg_precision, arg_scale);
                    Ok(Arc::new(array))
                }
                (data_type, output_type) => Err(ExecError::Operator(format!(
                    "Aggregate: unsupported MIN/MAX input {data_type} to output {output_type}"
                ))),
            }
        }
    }
}

#[allow(clippy::result_large_err)]
fn decimal_scale(data_type: &arrow::datatypes::DataType) -> Result<i8, ExecError> {
    match data_type {
        arrow::datatypes::DataType::Decimal128(_, scale) => Ok(*scale),
        data_type => Err(ExecError::Operator(format!(
            "Aggregate: decimal aggregate requires Decimal128, got {data_type}"
        ))),
    }
}

#[allow(clippy::result_large_err)]
fn scale_decimal(
    value: i128,
    input_scale: i8,
    output_scale: i8,
    context: &str,
) -> Result<i128, ExecError> {
    let exponent = i32::from(output_scale) - i32::from(input_scale);
    let scaled = if exponent >= 0 {
        value.checked_mul(10_i128.pow(exponent as u32))
    } else {
        value.checked_div(10_i128.pow((-exponent) as u32))
    };
    scaled.ok_or_else(|| ExecError::Operator(format!("Aggregate: {context} decimal overflow")))
}

#[allow(clippy::result_large_err)]
fn sort_morsels(
    morsels: Vec<RecordBatch>,
    sort: &pylon_plan::SortSpec,
    schema: SchemaRef,
) -> Result<Vec<RecordBatch>, ExecError> {
    let total_rows: usize = morsels.iter().map(|batch| batch.num_rows()).sum();
    if total_rows == 0 {
        return Ok(Vec::new());
    }
    let mut columns = Vec::with_capacity(sort.keys.len());
    for key in &sort.keys {
        let arrays = morsels
            .iter()
            .map(|batch| pylon_expr::eval(&key.expr, batch))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| ExecError::Operator(format!("Sort: {err}")))?;
        columns.push(
            concat(&arrays.iter().map(|a| a.as_ref()).collect::<Vec<_>>())
                .map_err(|err| ExecError::Operator(format!("Sort: {err}")))?,
        );
    }
    let sort_columns = columns
        .iter()
        .zip(&sort.keys)
        .map(|(column, key)| arrow::compute::SortColumn {
            values: column.clone(),
            options: Some(arrow::compute::SortOptions {
                descending: key.direction == Direction::Desc,
                nulls_first: key.direction == Direction::Asc,
            }),
        })
        .collect::<Vec<_>>();
    let indices = lexsort_to_indices(&sort_columns, None)
        .map_err(|err| ExecError::Operator(format!("Sort: {err}")))?;
    let batch = concat_batches(&schema, &morsels)
        .map_err(|err| ExecError::Operator(format!("Sort: {err}")))?;
    let sorted = take_record_batch(&batch, &indices)
        .map_err(|err| ExecError::Operator(format!("Sort: {err}")))?;
    Ok(vec![sorted])
}

fn truncate_batches(morsels: Vec<RecordBatch>, limit: u64) -> Vec<RecordBatch> {
    let mut remaining = limit;
    let mut out = Vec::new();
    for morsel in morsels {
        if remaining == 0 {
            break;
        }
        let keep = remaining.min(morsel.num_rows() as u64) as usize;
        if keep > 0 {
            out.push(morsel.slice(0, keep));
            remaining -= keep as u64;
        }
    }
    out
}

impl HashAggregateState {
    fn new(spec: &pylon_plan::AggregateSpec) -> Self {
        let arg_types = spec
            .aggs
            .iter()
            .map(|agg| {
                agg.arg
                    .as_ref()
                    .map_or(arrow::datatypes::DataType::Null, |arg| arg.data_type())
            })
            .collect();
        Self {
            arg_types,
            spec: spec.clone(),
            groups: Mutex::new(HashMap::new()),
        }
    }

    fn snapshot_for_finalize(&self) -> HashAggregateState {
        let groups = self
            .groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        HashAggregateState {
            arg_types: self.arg_types.clone(),
            spec: self.spec.clone(),
            groups: Mutex::new(groups),
        }
    }

    #[allow(clippy::result_large_err)]
    fn update(&self, morsel: &RecordBatch) -> Result<(), ExecError> {
        if morsel.num_rows() == 0 {
            return Ok(());
        }
        let key_arrays = self
            .spec
            .keys
            .iter()
            .map(|key| pylon_expr::eval(key, morsel))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| ExecError::Operator(format!("Aggregate key: {err}")))?;
        if key_arrays.len() != self.spec.keys.len() {
            return Err(ExecError::Internal(
                "aggregate key array count does not match group-by keys".into(),
            ));
        }
        if self.spec.keys.len() == 1 && *key_arrays[0].data_type() != self.spec.keys[0].data_type()
        {
            return Err(ExecError::Operator(format!(
                "Aggregate keys: RowConverter column schema mismatch, expected {} got {}",
                self.spec.keys[0].data_type(),
                key_arrays[0].data_type()
            )));
        }
        let arg_arrays = self
            .spec
            .aggs
            .iter()
            .map(|agg| {
                agg.arg
                    .as_ref()
                    .map_or(Ok::<Option<ArrayRef>, pylon_expr::ExprError>(None), |arg| {
                        pylon_expr::eval(arg, morsel).map(Some)
                    })
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| ExecError::Operator(format!("Aggregate arg: {err}")))?;
        let distinct_rows = self
            .spec
            .aggs
            .iter()
            .enumerate()
            .map(
                |(agg_index, agg)| -> Result<Option<arrow::row::Rows>, ExecError> {
                    if !agg.distinct || is_partial_distinct_payload(agg) {
                        return Ok(None);
                    }
                    let Some(array) = arg_arrays[agg_index].as_ref() else {
                        return Ok(None);
                    };
                    let converter =
                        RowConverter::new(vec![SortField::new(self.arg_types[agg_index].clone())])
                            .map_err(|err| ExecError::Operator(format!("Aggregate arg: {err}")))?;
                    converter
                        .convert_columns(std::slice::from_ref(array))
                        .map_err(|err| ExecError::Operator(format!("Aggregate arg: {err}")))
                        .map(Some)
                },
            )
            .collect::<Result<Vec<_>, _>>()?;
        let converter = RowConverter::new(
            self.spec
                .keys
                .iter()
                .map(|key| SortField::new(key.data_type()))
                .collect(),
        )
        .map_err(|err| ExecError::Operator(format!("Aggregate keys: {err}")))?;
        let encoded = if self.spec.keys.is_empty() {
            None
        } else {
            Some(
                converter
                    .convert_columns(&key_arrays)
                    .map_err(|err| ExecError::Operator(format!("Aggregate keys: {err}")))?,
            )
        };

        let mut encoded_keys = Vec::with_capacity(morsel.num_rows());
        for row in 0..morsel.num_rows() {
            let key = encoded
                .as_ref()
                .map_or(Vec::new(), |rows| rows.row(row).data().to_vec());
            encoded_keys.push((key, row));
        }
        for (key, row) in encoded_keys {
            let mut groups = self.groups.lock().unwrap_or_else(PoisonError::into_inner);
            let states = groups.entry(key).or_default();
            if states.len() < self.spec.aggs.len() {
                states.resize_with(self.spec.aggs.len(), AggValue::default);
            }
            for (agg_index, agg) in self.spec.aggs.iter().enumerate() {
                let state = &mut states[agg_index];
                match agg.func {
                    AggFunc::Count => {
                        if let Some(array) = &arg_arrays[agg_index] {
                            if !array.is_null(row) {
                                if agg.distinct {
                                    if is_partial_distinct_payload(agg) {
                                        let values = array
                                            .as_any()
                                            .downcast_ref::<arrow::array::BinaryArray>()
                                            .ok_or_else(|| {
                                                ExecError::Internal(
                                                    "distinct aggregate partial requires Binary"
                                                        .into(),
                                                )
                                            })?;
                                        if !values.is_null(row) {
                                            let blob = values.value(row);
                                            for value in decode_distinct_blob(blob)? {
                                                state
                                                    .distinct
                                                    .get_or_insert_default()
                                                    .insert(value);
                                            }
                                        }
                                    } else {
                                        let rows = distinct_rows[agg_index]
                                            .as_ref()
                                            .expect("distinct aggregate rows");
                                        state
                                            .distinct
                                            .get_or_insert_default()
                                            .insert(rows.row(row).data().to_vec());
                                    }
                                } else {
                                    state.count += 1;
                                }
                            }
                        } else {
                            state.count += 1;
                        }
                    }
                    AggFunc::Sum | AggFunc::Avg => {
                        let Some(array) = arg_arrays[agg_index].as_ref() else {
                            continue;
                        };
                        let Some(value) =
                            Value::from_arrow(array.as_ref(), row, &self.arg_types[agg_index])
                        else {
                            continue;
                        };
                        match value {
                            Value::Int(value) => {
                                state.sum_i64 += value;
                                state.sum_f64 += value as f64;
                            }
                            Value::Float(value) => state.sum_f64 += value,
                            Value::Decimal(value) => {
                                let input_scale = decimal_scale(&self.arg_types[agg_index])?;
                                if agg.func == AggFunc::Sum {
                                    let output_scale = decimal_scale(&agg.data_type)?;
                                    let normalized =
                                        scale_decimal(value, input_scale, output_scale, "SUM")?;
                                    state.sum_decimal = state
                                        .sum_decimal
                                        .checked_add(normalized)
                                        .ok_or_else(|| {
                                        ExecError::Operator(
                                            "Aggregate: SUM decimal overflow".into(),
                                        )
                                    })?;
                                } else {
                                    state.avg_decimal_count += 1;
                                    state.sum_decimal =
                                        state.sum_decimal.checked_add(value).ok_or_else(|| {
                                            ExecError::Operator(
                                                "Aggregate: AVG decimal overflow".into(),
                                            )
                                        })?;
                                }
                            }
                        }
                    }
                    AggFunc::Min | AggFunc::Max => {
                        let Some(array) = arg_arrays[agg_index].as_ref() else {
                            continue;
                        };
                        let Some(value) =
                            Value::from_arrow(array.as_ref(), row, &self.arg_types[agg_index])
                        else {
                            continue;
                        };
                        state.min_max = Some(match state.min_max.take() {
                            None => value,
                            Some(current) => {
                                let replace = match agg.func {
                                    AggFunc::Min => value < current,
                                    _ => value > current,
                                };
                                if replace { value } else { current }
                            }
                        });
                    }
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn finalize(&self) -> Result<Vec<RecordBatch>, ExecError> {
        let groups = self
            .groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if groups.is_empty() && self.spec.keys.is_empty() {
            let arrays = self
                .spec
                .aggs
                .iter()
                .map(|agg| {
                    if agg.func == AggFunc::Count {
                        if is_partial_distinct_count(agg) {
                            Arc::new(arrow::array::BinaryArray::from_iter_values([
                                Vec::<u8>::new(),
                            ])) as ArrayRef
                        } else {
                            Arc::new(arrow::array::Int64Array::from(vec![0_i64])) as ArrayRef
                        }
                    } else {
                        arrow::array::new_null_array(&agg.data_type, 1)
                    }
                })
                .collect::<Vec<_>>();
            let batch = RecordBatch::try_new(self.spec.schema.clone(), arrays)
                .map_err(|err| ExecError::Operator(format!("Aggregate: {err}")))?;
            return Ok(vec![batch]);
        }
        let mut keys = Vec::with_capacity(groups.len());
        let mut values = Vec::with_capacity(groups.len());
        for (key, mut value) in groups {
            let required = self.spec.aggs.len();
            if value.len() < required {
                value.resize_with(required, AggValue::default);
            }
            keys.push(key);
            values.push(value);
        }
        let key_arrays = decode_group_keys(&self.spec, &keys)?;
        let agg_arrays = build_aggregate_arrays(&self.spec, &values)?;
        let batch = RecordBatch::try_new(
            self.spec.schema.clone(),
            key_arrays.into_iter().chain(agg_arrays).collect(),
        )
        .map_err(|err| ExecError::Operator(format!("Aggregate: {err}")))?;
        Ok(vec![batch])
    }
}

impl PipelineDriver {
    #[allow(clippy::result_large_err)]
    fn collect_build_batches(
        &self,
        splits: &[Box<dyn pylon_table::ScanSplit>],
    ) -> Result<Vec<RecordBatch>, ExecError> {
        if splits.is_empty() {
            return Ok(Vec::new());
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(self.io_threads.max(1))
            .thread_name("pylon-join-io")
            .enable_all()
            .build()
            .map_err(|err| ExecError::Internal(format!("failed to start IO runtime: {err}")))?;
        let (tx, rx) = async_channel::bounded::<RecordBatch>(self.queue_depth.max(1));
        let failure: Failure = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let config = source::MorselConfig {
            rows: self.morsel_rows,
            bytes: self.morsel_bytes,
        };
        let tasks = splits
            .iter()
            .map(|split| {
                let tx = tx.clone();
                let failure = failure.clone();
                let stop = stop.clone();
                let split_desc = split.describe();
                let open = split.open(self.morsel_rows);
                runtime.spawn(async move {
                    if let Err(err) = source::pump(open, config, &tx, &stop).await {
                        record_failure(
                            &failure,
                            &stop,
                            ExecError::Scan {
                                split: split_desc,
                                source: err,
                            },
                        );
                    }
                })
            })
            .collect::<Vec<_>>();
        drop(tx);
        let mut batches = Vec::new();
        runtime.block_on(async {
            while let Ok(batch) = rx.recv().await {
                batches.push(batch);
            }
        });
        runtime.block_on(async {
            for task in tasks {
                if task.await.is_err() {
                    record_failure(
                        &failure,
                        &stop,
                        ExecError::Internal("IO task panicked".into()),
                    );
                }
            }
        });
        drop(runtime);
        if let Some(err) = failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            return Err(err);
        }
        Ok(batches)
    }

    /// 同步驱动一条 Pipeline，返回结果 Morsel 列表（顺序不保证）。
    ///
    /// 内部自建 tokio runtime 承担 IO，并派生专用计算线程；调用方无需在异步上下文中。
    #[allow(clippy::result_large_err)]
    pub fn run(&self, pipeline: &Pipeline) -> Result<Vec<RecordBatch>, ExecError> {
        if pipeline.limit == Some(0) {
            return Ok(Vec::new());
        }
        self.materialize_subqueries(pipeline)?;
        if pipeline.join_stages.is_empty() {
            return self.run_linear(pipeline);
        }
        self.run_join_stages(pipeline)
    }

    #[allow(clippy::result_large_err)]
    fn materialize_subqueries(&self, pipeline: &Pipeline) -> Result<(), ExecError> {
        for subquery in &pipeline.subqueries {
            match &subquery.value {
                pylon_plan::SubqueryValue::Bool(value) => {
                    let batches = self.run(&subquery.pipeline)?;
                    value.set(batches.iter().any(|batch| batch.num_rows() > 0));
                }
                pylon_plan::SubqueryValue::Scalar(value) => {
                    let batches = self.run(&subquery.pipeline)?;
                    let schema = subquery.pipeline.output_schema.clone();
                    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
                    if row_count > 1 {
                        return Err(ExecError::Operator(
                            "scalar subquery returned more than one row".to_string(),
                        ));
                    }
                    let scalar = batches
                        .iter()
                        .find(|batch| batch.num_rows() > 0)
                        .map(|batch| scalar_at(batch.column(0).as_ref(), 0))
                        .unwrap_or_else(|| Scalar::Null(schema.field(0).data_type().clone()));
                    value.set(Some(scalar));
                }
                pylon_plan::SubqueryValue::List(value) => {
                    let batches = self.run(&subquery.pipeline)?;
                    let schema = subquery.pipeline.output_schema.clone();
                    if batches.is_empty() {
                        value.set(arrow::array::new_null_array(schema.field(0).data_type(), 0));
                    } else {
                        let list = concat_batches(&schema, &batches).map_err(|error| {
                            ExecError::Operator(format!("IN subquery: {error}"))
                        })?;
                        value.set(list.column(0).clone());
                    }
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn run_join_stages(&self, pipeline: &Pipeline) -> Result<Vec<RecordBatch>, ExecError> {
        let Some(first_stage) = pipeline.join_stages.first() else {
            return Err(ExecError::Internal("join stages empty".into()));
        };
        let mut current = if let Some(source) = &pipeline.source_pipeline {
            self.run(source)?
        } else {
            self.collect_build_batches(&pipeline.scan.splits)?
        };
        if current.is_empty() {
            current.push(empty_batch(first_stage.spec.schema.clone())?);
        }
        for stage in &pipeline.join_stages {
            let build_schema = stage
                .build_schema
                .clone()
                .ok_or_else(|| ExecError::Internal("join build schema missing".into()))?;
            let build_batches = if let Some(build_pipeline) = &stage.build_pipeline {
                self.run(build_pipeline)?
            } else {
                let build_scan = stage
                    .build_scan
                    .as_ref()
                    .ok_or_else(|| ExecError::Internal("join build scan missing".into()))?;
                self.collect_build_batches(&build_scan.splits)?
            };
            let state = Arc::new(HashJoinState::new(
                &stage.spec,
                build_schema,
                build_batches,
            )?);
            let mut joined = self.run_stage_probe(&state, current.clone())?;
            if stage.spec.kind == pylon_sql::JoinKind::Right {
                joined.push(state.unmatched_build_output()?);
            }
            current = joined;
        }
        self.finish_join_batches(pipeline, current)
    }

    #[allow(clippy::result_large_err)]
    fn run_stage_probe(
        &self,
        state: &Arc<HashJoinState>,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, ExecError> {
        let (input_tx, input_rx) = async_channel::bounded::<RecordBatch>(self.queue_depth.max(1));
        let (output_tx, output_rx) = async_channel::bounded::<RecordBatch>(self.queue_depth.max(1));
        let stop = Arc::new(AtomicBool::new(false));
        let failure: Failure = Arc::default();
        let mut workers = Vec::with_capacity(self.compute_threads.max(1));
        for index in 0..self.compute_threads.max(1) {
            let input_rx = input_rx.clone();
            let output_tx = output_tx.clone();
            let worker_stop = stop.clone();
            let worker_failure = failure.clone();
            let state = state.clone();
            let worker = move || {
                while !worker_stop.load(Ordering::Acquire) {
                    let Ok(batch) = input_rx.recv_blocking() else {
                        break;
                    };
                    match state.probe(&batch) {
                        Ok(joined) => {
                            if joined.num_rows() > 0 && output_tx.send_blocking(joined).is_err() {
                                return;
                            }
                        }
                        Err(err) => {
                            record_failure(&worker_failure, &worker_stop, err);
                            return;
                        }
                    }
                }
            };
            match thread::Builder::new()
                .name(format!("pylon-join-compute-{index}"))
                .spawn(worker)
            {
                Ok(handle) => workers.push(handle),
                Err(err) => {
                    record_failure(
                        &failure,
                        &stop,
                        ExecError::Internal(format!("failed to spawn join compute thread: {err}")),
                    );
                    break;
                }
            }
        }
        drop(output_tx);
        let input_stop = stop.clone();
        let input_sender = thread::Builder::new()
            .name("pylon-join-input".into())
            .spawn(move || {
                for batch in batches {
                    if input_stop.load(Ordering::Acquire) {
                        break;
                    }
                    if input_tx.send_blocking(batch).is_err() {
                        break;
                    }
                }
            })
            .map_err(|err| {
                ExecError::Internal(format!("failed to spawn join input thread: {err}"))
            })?;
        let mut joined = Vec::new();
        while let Ok(batch) = output_rx.recv_blocking() {
            joined.push(batch);
        }
        input_sender
            .join()
            .map_err(|_| ExecError::Internal("join input thread panicked".into()))?;
        for worker in workers {
            if worker.join().is_err() {
                record_failure(
                    &failure,
                    &stop,
                    ExecError::Internal("join compute thread panicked".into()),
                );
            }
        }
        if let Some(err) = failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            return Err(err);
        }
        Ok(joined)
    }

    #[allow(clippy::result_large_err)]
    fn finish_join_batches(
        &self,
        pipeline: &Pipeline,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, ExecError> {
        let state = State::new(pipeline, None);
        let (input_tx, input_rx) = async_channel::bounded::<RecordBatch>(self.queue_depth.max(1));
        let stop = Arc::new(AtomicBool::new(false));
        let failure: Failure = Arc::default();
        let ops: Arc<[Operator]> = pipeline.ops.clone().into();
        let barrier = state.is_barrier() || pipeline.sort.is_some();
        let sink = Arc::new(Sink::new(if barrier { None } else { pipeline.limit }));
        let mut workers = Vec::with_capacity(self.compute_threads.max(1));
        for index in 0..self.compute_threads.max(1) {
            let input_rx = input_rx.clone();
            let ops = ops.clone();
            let sink = sink.clone();
            let state = state.clone();
            let worker_stop = stop.clone();
            let worker_failure = failure.clone();
            let worker =
                move || compute_loop(input_rx, &ops, &sink, &state, &worker_stop, &worker_failure);
            match thread::Builder::new()
                .name(format!("pylon-post-join-compute-{index}"))
                .spawn(worker)
            {
                Ok(handle) => workers.push(handle),
                Err(err) => {
                    record_failure(
                        &failure,
                        &stop,
                        ExecError::Internal(format!(
                            "failed to spawn post-join compute thread: {err}"
                        )),
                    );
                    break;
                }
            }
        }
        for batch in batches {
            if stop.load(Ordering::Acquire) {
                break;
            }
            if input_tx.send_blocking(batch).is_err() {
                break;
            }
        }
        drop(input_tx);
        for worker in workers {
            if worker.join().is_err() {
                record_failure(
                    &failure,
                    &stop,
                    ExecError::Internal("post-join compute thread panicked".into()),
                );
            }
        }
        if let Some(err) = failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            return Err(err);
        }
        let mut output = sink.take_morsels();
        if pipeline.pre_aggregate.is_some() {
            if let Some(spec) = &pipeline.pre_aggregate {
                let state = HashAggregateState::new(spec);
                for batch in &output {
                    state.update(batch)?;
                }
                output = state.finalize()?;
            }
            if let Some(predicate) = &pipeline.pre_aggregate_filter {
                output = output
                    .into_iter()
                    .map(|batch| {
                        pipeline::eval(
                            &Operator::Filter {
                                predicate: predicate.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some((exprs, schema)) = &pipeline.pre_aggregate_projection {
                output = output
                    .into_iter()
                    .map(|batch| {
                        pipeline::eval(
                            &Operator::Project {
                                exprs: exprs.clone(),
                                schema: schema.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some(spec) = &pipeline.aggregate {
                let state = HashAggregateState::new(spec);
                for batch in &output {
                    state.update(batch)?;
                }
                output = state.finalize()?;
            }
            if let Some(predicate) = &pipeline.post_aggregate_filter {
                output = output
                    .into_iter()
                    .map(|batch| {
                        pipeline::eval(
                            &Operator::Filter {
                                predicate: predicate.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some((exprs, schema)) = &pipeline.post_aggregate_projection {
                output = output
                    .into_iter()
                    .map(|batch| {
                        pipeline::eval(
                            &Operator::Project {
                                exprs: exprs.clone(),
                                schema: schema.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some(sort) = &pipeline.sort {
                output = sort_morsels(output, sort, pipeline.output_schema.clone())?;
            }
            if let Some(limit) = pipeline.limit {
                output = truncate_batches(output, limit);
            }
            return Ok(output);
        }
        if let Some(aggregate) = state.take_aggregate() {
            output = aggregate.finalize()?;
            if let Some(predicate) = &pipeline.post_aggregate_filter {
                output = output
                    .into_iter()
                    .map(|batch| {
                        #[allow(clippy::result_large_err)]
                        pipeline::eval(
                            &Operator::Filter {
                                predicate: predicate.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some((exprs, schema)) = &pipeline.post_aggregate_projection {
                output = output
                    .into_iter()
                    .map(|batch| {
                        pipeline::eval(
                            &Operator::Project {
                                exprs: exprs.clone(),
                                schema: schema.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
        }
        if let Some(sort) = &pipeline.sort {
            output = sort_morsels(output, sort, pipeline.output_schema.clone())?;
        }
        if let Some(limit) = pipeline.limit {
            output = truncate_batches(output, limit);
        }
        Ok(output)
    }

    #[allow(clippy::result_large_err)]
    fn run_linear(&self, pipeline: &Pipeline) -> Result<Vec<RecordBatch>, ExecError> {
        self.run_linear_with_join(pipeline, None)
    }

    #[allow(clippy::result_large_err)]
    fn run_linear_with_join(
        &self,
        pipeline: &Pipeline,
        join: Option<Arc<HashJoinState>>,
    ) -> Result<Vec<RecordBatch>, ExecError> {
        if pipeline.limit == Some(0) || pipeline.scan.splits.is_empty() {
            return Ok(Vec::new());
        }

        let stop = Arc::new(AtomicBool::new(false));
        let failure: Failure = Arc::default();
        let (tx, rx) = async_channel::bounded::<RecordBatch>(self.queue_depth.max(1));

        // ---- IO 侧：每个扫描单元一个 tokio 任务 ----
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(self.io_threads.max(1))
            .thread_name("pylon-io")
            .enable_all()
            .build()
            .map_err(|e| ExecError::Internal(format!("failed to start IO runtime: {e}")))?;

        let io_tasks: Vec<_> = pipeline
            .scan
            .splits
            .iter()
            .map(|split| {
                let tx = tx.clone();
                let stop = stop.clone();
                let failure = failure.clone();
                let split_desc = split.describe();
                let morsel = source::MorselConfig {
                    rows: self.morsel_rows,
                    bytes: self.morsel_bytes,
                };
                let open = split.open(self.morsel_rows);
                runtime.spawn(async move {
                    if let Err(err) = source::pump(open, morsel, &tx, &stop).await {
                        record_failure(
                            &failure,
                            &stop,
                            ExecError::Scan {
                                split: split_desc,
                                source: err,
                            },
                        );
                    }
                })
            })
            .collect();
        // 发送端只由 IO 任务持有：全部结束后队列关闭，计算线程据此自然退出
        drop(tx);

        // ---- 计算侧：固定数量的专用线程 ----
        let ops: Arc<[Operator]> = pipeline.ops.clone().into();
        let state = State::new(pipeline, join);
        let barrier = state.is_barrier()
            || pipeline.pre_aggregate.is_some()
            || state.join.is_some()
            || pipeline.sort.is_some();
        let sink = Arc::new(Sink::new(if barrier { None } else { pipeline.limit }));
        let mut workers = Vec::with_capacity(self.compute_threads.max(1));
        for i in 0..self.compute_threads.max(1) {
            let worker = {
                let rx = rx.clone();
                let ops = ops.clone();
                let sink = sink.clone();
                let state = state.clone();
                let stop = stop.clone();
                let failure = failure.clone();
                move || compute_loop(rx, &ops, &sink, &state, &stop, &failure)
            };
            match thread::Builder::new()
                .name(format!("pylon-compute-{i}"))
                .spawn(worker)
            {
                Ok(handle) => workers.push(handle),
                Err(e) => {
                    record_failure(
                        &failure,
                        &stop,
                        ExecError::Internal(format!("failed to spawn compute thread: {e}")),
                    );
                    break;
                }
            }
        }
        drop(rx);

        for worker in workers {
            if worker.join().is_err() {
                record_failure(
                    &failure,
                    &stop,
                    ExecError::Internal("compute thread panicked".into()),
                );
            }
        }
        // 计算线程全部退出 ⇒ 所有接收端已释放 ⇒ 阻塞在 send 的 IO 任务立即失败并返回
        runtime.block_on(async {
            for task in io_tasks {
                if task.await.is_err() {
                    record_failure(
                        &failure,
                        &stop,
                        ExecError::Internal("IO task panicked".into()),
                    );
                }
            }
        });
        drop(runtime);

        if let Some(err) = failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            return Err(err);
        }
        let morsels = sink.take_morsels();
        let morsels = if let Some(spec) = &pipeline.pre_aggregate {
            let state = HashAggregateState::new(spec);
            for batch in &morsels {
                state.update(batch)?;
            }
            let mut batches = state.finalize()?;
            if let Some(predicate) = &pipeline.pre_aggregate_filter {
                batches = batches
                    .into_iter()
                    .map(|batch| {
                        #[allow(clippy::result_large_err)]
                        pipeline::eval(
                            &Operator::Filter {
                                predicate: predicate.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some((exprs, schema)) = &pipeline.pre_aggregate_projection {
                batches = batches
                    .into_iter()
                    .map(|batch| {
                        #[allow(clippy::result_large_err)]
                        pipeline::eval(
                            &Operator::Project {
                                exprs: exprs.clone(),
                                schema: schema.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            batches
        } else {
            morsels
        };
        let morsels = if let Some(spec) = &pipeline.aggregate {
            let state = HashAggregateState::new(spec);
            for batch in &morsels {
                state.update(batch)?;
            }
            state.finalize()?
        } else {
            morsels
        };
        if let Some(aggregate) = state.take_aggregate() {
            let mut batches = aggregate.finalize()?;
            if let Some(predicate) = &pipeline.post_aggregate_filter {
                batches = batches
                    .into_iter()
                    .map(|batch| {
                        #[allow(clippy::result_large_err)]
                        pipeline::eval(
                            &Operator::Filter {
                                predicate: predicate.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some((exprs, schema)) = &pipeline.post_aggregate_projection {
                batches = batches
                    .into_iter()
                    .map(|batch| {
                        #[allow(clippy::result_large_err)]
                        pipeline::eval(
                            &Operator::Project {
                                exprs: exprs.clone(),
                                schema: schema.clone(),
                            },
                            &batch,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
            }
            if let Some(sort) = &pipeline.sort {
                batches = sort_morsels(batches, sort, pipeline.output_schema.clone())?;
            }
            if let Some(limit) = pipeline.limit {
                batches = truncate_batches(batches, limit);
            }
            return Ok(batches);
        }
        if let Some(sort) = &pipeline.sort {
            let mut batches = sort_morsels(morsels, sort, pipeline.output_schema.clone())?;
            if let Some(limit) = pipeline.limit {
                batches = truncate_batches(batches, limit);
            }
            return Ok(batches);
        }
        Ok(morsels)
    }

    /// Execute an already-materialized hash join.  Distributed workers use this
    /// after exchanging hash-key partitions for both join inputs.
    #[allow(clippy::result_large_err)]
    pub fn run_prebuilt_hash_join(
        &self,
        spec: &JoinSpec,
        build_schema: SchemaRef,
        probe_batches: Vec<RecordBatch>,
        build_batches: Vec<RecordBatch>,
        ops: &[Operator],
        output_schema: SchemaRef,
    ) -> Result<Vec<RecordBatch>, ExecError> {
        let state = Arc::new(HashJoinState::new(spec, build_schema, build_batches)?);
        let mut batches = self.run_stage_probe(&state, probe_batches.clone())?;
        if spec.kind == pylon_sql::JoinKind::Right {
            batches.push(state.unmatched_build_output()?);
        }
        batches
            .into_iter()
            .map(|batch| {
                let mut batch = batch;
                for op in ops {
                    batch = pipeline::eval(op, &batch)?;
                }
                if batch.schema() != output_schema {
                    return Err(ExecError::Internal(
                        "join projection output differs from planned schema".into(),
                    ));
                }
                Ok(batch)
            })
            .collect()
    }

    /// Execute post-join operators over an already-materialized join stream.
    ///
    /// The distributed coordinator uses this after each join edge has been
    /// exchanged and merged across workers.
    #[allow(clippy::result_large_err)]
    pub fn run_prebuilt_post_join(
        &self,
        pipeline: &Pipeline,
        batches: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, ExecError> {
        self.finish_join_batches(pipeline, batches)
    }
}

/// Evaluate one operator against an already materialized Arrow batch.
#[allow(clippy::result_large_err)]
pub fn eval_operator(operator: &Operator, batch: &RecordBatch) -> Result<RecordBatch, ExecError> {
    pipeline::eval(operator, batch)
}

/// 计算线程主循环：认领 Morsel → 依次过算子 → 推入 Sink。全程同步，无 await。
fn compute_loop(
    rx: Receiver<RecordBatch>,
    ops: &[Operator],
    sink: &Sink,
    state: &State,
    stop: &AtomicBool,
    failure: &Failure,
) {
    while !stop.load(Ordering::Acquire) {
        let Ok(mut morsel) = rx.recv_blocking() else {
            break;
        };
        if state.join.is_some() {
            morsel = match state.join_probe(&morsel) {
                Ok(joined) => joined,
                Err(err) => {
                    record_failure(failure, stop, err);
                    return;
                }
            };
        }
        for op in ops {
            match pipeline::eval(op, &morsel) {
                Ok(next) => morsel = next,
                Err(e) => {
                    record_failure(failure, stop, e);
                    return;
                }
            }
        }
        if let Err(err) = state.push(&morsel) {
            record_failure(failure, stop, err);
            return;
        }
        if sink.push(morsel) {
            stop.store(true, Ordering::Release);
            return;
        }
    }
}

/// Partial aggregate 输出的中间列名。
const PARTIAL_COUNT_COLUMN: &str = "pylon_count";
const PARTIAL_SUM_COLUMN: &str = "pylon_sum";
const PARTIAL_MIN_COLUMN: &str = "pylon_min";
const PARTIAL_MAX_COLUMN: &str = "pylon_max";
const PARTIAL_AVG_SUM_COLUMN: &str = "pylon_avg_sum";
const PARTIAL_AVG_COUNT_COLUMN: &str = "pylon_avg_count";
const PARTIAL_DISTINCT_COLUMN: &str = "pylon_distinct";

fn is_partial_distinct_count(agg: &pylon_plan::AggExpr) -> bool {
    agg.func == AggFunc::Count
        && agg.distinct
        && agg.name == PARTIAL_DISTINCT_COLUMN
        && agg.data_type == DataType::Binary
}

fn is_partial_distinct_payload(agg: &pylon_plan::AggExpr) -> bool {
    agg.distinct
        && agg.arg.as_ref().is_some_and(|arg| match arg {
            pylon_expr::Expr::Column { name, .. } => name.as_ref() == PARTIAL_DISTINCT_COLUMN,
            _ => false,
        })
}

#[allow(clippy::result_large_err)]
fn encode_distinct_blob(
    distinct: Option<&std::collections::HashSet<Vec<u8>>>,
) -> Result<Vec<u8>, ExecError> {
    let mut blob = Vec::new();
    if let Some(distinct) = distinct {
        blob.extend_from_slice(&(distinct.len() as u64).to_le_bytes());
        for value in distinct {
            blob.extend_from_slice(&(value.len() as u64).to_le_bytes());
            blob.extend_from_slice(value);
        }
    } else {
        blob.extend_from_slice(&0_u64.to_le_bytes());
    }
    Ok(blob)
}

#[allow(clippy::result_large_err)]
fn decode_distinct_blob(mut blob: &[u8]) -> Result<Vec<Vec<u8>>, ExecError> {
    #[allow(clippy::result_large_err)]
    let mut read = |count: usize| -> Result<&[u8], ExecError> {
        if blob.len() < count {
            return Err(ExecError::Operator(
                "Aggregate: invalid distinct blob".into(),
            ));
        }
        let (value, rest) = blob.split_at(count);
        blob = rest;
        Ok(value)
    };
    let count = u64::from_le_bytes(read(8)?.try_into().expect("fixed-size length")) as usize;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let length = u64::from_le_bytes(read(8)?.try_into().expect("fixed-size length")) as usize;
        values.push(read(length)?.to_vec());
    }
    if !blob.is_empty() {
        return Err(ExecError::Operator(
            "Aggregate: trailing distinct blob".into(),
        ));
    }
    Ok(values)
}

/// Partial aggregate 输出的中间 schema：keys 原样在前，聚合输出展开为中间列。
pub fn partial_aggregate_schema(spec: &pylon_plan::AggregateSpec) -> arrow::datatypes::SchemaRef {
    let mut fields = spec
        .keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            arrow::datatypes::Field::new(format!("pylon_key_{index}"), key.data_type(), true)
        })
        .collect::<Vec<_>>();
    for agg in &spec.aggs {
        match agg.func {
            AggFunc::Count => fields.push(arrow::datatypes::Field::new(
                if agg.distinct {
                    PARTIAL_DISTINCT_COLUMN
                } else {
                    PARTIAL_COUNT_COLUMN
                },
                if agg.distinct {
                    DataType::Binary
                } else {
                    DataType::Int64
                },
                true,
            )),
            AggFunc::Sum => fields.push(arrow::datatypes::Field::new(
                PARTIAL_SUM_COLUMN,
                agg.data_type.clone(),
                true,
            )),
            AggFunc::Min => fields.push(arrow::datatypes::Field::new(
                PARTIAL_MIN_COLUMN,
                agg.data_type.clone(),
                true,
            )),
            AggFunc::Max => fields.push(arrow::datatypes::Field::new(
                PARTIAL_MAX_COLUMN,
                agg.data_type.clone(),
                true,
            )),
            AggFunc::Avg => {
                let sum_type = avg_sum_type(agg);
                fields.push(arrow::datatypes::Field::new(
                    PARTIAL_AVG_SUM_COLUMN,
                    sum_type,
                    true,
                ));
                fields.push(arrow::datatypes::Field::new(
                    PARTIAL_AVG_COUNT_COLUMN,
                    DataType::Int64,
                    true,
                ));
            }
        }
    }
    Arc::new(Schema::new(fields))
}

fn avg_sum_type(agg: &AggExpr) -> DataType {
    agg.arg
        .as_ref()
        .map_or(DataType::Null, |arg| arg.data_type())
}

/// 执行 partial aggregate 并输出中间 schema。
#[allow(clippy::result_large_err)]
pub fn execute_partial_aggregate(
    mut pipeline: Pipeline,
    spec: &pylon_plan::AggregateSpec,
    driver: &PipelineDriver,
) -> Result<Vec<RecordBatch>, ExecError> {
    pipeline.aggregate = Some(partial_aggregate_spec(spec));
    pipeline.output_schema = partial_aggregate_schema(spec);
    pipeline.post_aggregate_projection = None;
    driver.run(&pipeline)
}

pub fn partial_aggregate_spec(spec: &pylon_plan::AggregateSpec) -> pylon_plan::AggregateSpec {
    let mut aggs = Vec::new();
    for agg in &spec.aggs {
        match agg.func {
            AggFunc::Count => aggs.push(AggExpr {
                func: AggFunc::Count,
                arg: if agg.distinct { agg.arg.clone() } else { None },
                distinct: agg.distinct,
                name: if agg.distinct {
                    PARTIAL_DISTINCT_COLUMN.to_string()
                } else {
                    PARTIAL_COUNT_COLUMN.to_string()
                },
                data_type: if agg.distinct {
                    DataType::Binary
                } else {
                    DataType::Int64
                },
            }),
            AggFunc::Sum => aggs.push(AggExpr {
                func: AggFunc::Sum,
                arg: agg.arg.clone(),
                distinct: false,
                name: PARTIAL_SUM_COLUMN.to_string(),
                data_type: agg.data_type.clone(),
            }),
            AggFunc::Min => aggs.push(AggExpr {
                func: AggFunc::Min,
                arg: agg.arg.clone(),
                distinct: false,
                name: PARTIAL_MIN_COLUMN.to_string(),
                data_type: agg.data_type.clone(),
            }),
            AggFunc::Max => aggs.push(AggExpr {
                func: AggFunc::Max,
                arg: agg.arg.clone(),
                distinct: false,
                name: PARTIAL_MAX_COLUMN.to_string(),
                data_type: agg.data_type.clone(),
            }),
            AggFunc::Avg => {
                aggs.push(AggExpr {
                    func: AggFunc::Sum,
                    arg: agg.arg.clone(),
                    distinct: false,
                    name: PARTIAL_AVG_SUM_COLUMN.to_string(),
                    data_type: avg_sum_type(agg),
                });
                aggs.push(AggExpr {
                    func: AggFunc::Count,
                    arg: agg.arg.clone(),
                    distinct: false,
                    name: PARTIAL_AVG_COUNT_COLUMN.to_string(),
                    data_type: DataType::Int64,
                });
            }
        }
    }
    let mut keys = Vec::with_capacity(spec.keys.len());
    for key in &spec.keys {
        keys.push(key.clone());
    }
    pylon_plan::AggregateSpec {
        keys,
        aggs,
        schema: partial_aggregate_schema(spec),
    }
}

/// 合并 partial aggregate 中间批次为最终结果。
#[allow(clippy::result_large_err)]
pub fn merge_partial_aggregate(
    spec: &pylon_plan::AggregateSpec,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ExecError> {
    let merge = merge_aggregate_spec(spec);
    let state = HashAggregateState::new(&merge.spec);
    for batch in &batches {
        state.update(batch)?;
    }
    let snapshot = snapshot_for_finalize(&state);
    let mut result = snapshot.finalize()?;
    if let Some((exprs, schema)) = &merge.post_projection {
        result = result
            .into_iter()
            .map(|batch| {
                pipeline::eval(
                    &Operator::Project {
                        exprs: exprs.clone(),
                        schema: schema.clone(),
                    },
                    &batch,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
    }
    Ok(result)
}

fn snapshot_for_finalize(state: &HashAggregateState) -> HashAggregateState {
    let groups = state
        .groups
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    HashAggregateState {
        arg_types: state.arg_types.clone(),
        spec: state.spec.clone(),
        groups: Mutex::new(groups),
    }
}

struct MergeAggregate {
    spec: pylon_plan::AggregateSpec,
    post_projection: Option<(Vec<Expr>, SchemaRef)>,
}

/// 由 final spec 构造对 partial 中间 schema 的 merge spec。
fn merge_aggregate_spec(spec: &pylon_plan::AggregateSpec) -> MergeAggregate {
    let keys = spec
        .keys
        .iter()
        .enumerate()
        .map(|(index, key)| Expr::column(index, &format!("pylon_key_{index}"), key.data_type()))
        .collect::<Vec<_>>();
    let mut merge_aggs = Vec::new();
    let mut column = spec.keys.len();
    let mut needs_avg_projection = false;
    for agg in &spec.aggs {
        match agg.func {
            AggFunc::Count => {
                if agg.distinct {
                    merge_aggs.push(AggExpr {
                        func: AggFunc::Count,
                        arg: Some(Expr::column(
                            column,
                            PARTIAL_DISTINCT_COLUMN,
                            DataType::Binary,
                        )),
                        distinct: true,
                        name: agg.name.clone(),
                        data_type: DataType::Int64,
                    });
                } else {
                    merge_aggs.push(AggExpr {
                        func: AggFunc::Sum,
                        arg: Some(Expr::column(column, PARTIAL_COUNT_COLUMN, DataType::Int64)),
                        distinct: false,
                        name: agg.name.clone(),
                        data_type: DataType::Int64,
                    });
                }
                column += 1;
            }
            AggFunc::Sum => {
                merge_aggs.push(AggExpr {
                    func: AggFunc::Sum,
                    arg: Some(Expr::column(
                        column,
                        PARTIAL_SUM_COLUMN,
                        agg.data_type.clone(),
                    )),
                    distinct: false,
                    name: agg.name.clone(),
                    data_type: agg.data_type.clone(),
                });
                column += 1;
            }
            AggFunc::Min => {
                merge_aggs.push(AggExpr {
                    func: AggFunc::Min,
                    arg: Some(Expr::column(
                        column,
                        PARTIAL_MIN_COLUMN,
                        agg.data_type.clone(),
                    )),
                    distinct: false,
                    name: agg.name.clone(),
                    data_type: agg.data_type.clone(),
                });
                column += 1;
            }
            AggFunc::Max => {
                merge_aggs.push(AggExpr {
                    func: AggFunc::Max,
                    arg: Some(Expr::column(
                        column,
                        PARTIAL_MAX_COLUMN,
                        agg.data_type.clone(),
                    )),
                    distinct: false,
                    name: agg.name.clone(),
                    data_type: agg.data_type.clone(),
                });
                column += 1;
            }
            AggFunc::Avg => {
                merge_aggs.push(AggExpr {
                    func: AggFunc::Sum,
                    arg: Some(Expr::column(
                        column,
                        PARTIAL_AVG_SUM_COLUMN,
                        avg_sum_type(agg),
                    )),
                    distinct: false,
                    name: format!("{PARTIAL_AVG_SUM_COLUMN}_merged"),
                    data_type: avg_sum_type(agg),
                });
                merge_aggs.push(AggExpr {
                    func: AggFunc::Sum,
                    arg: Some(Expr::column(
                        column + 1,
                        PARTIAL_AVG_COUNT_COLUMN,
                        DataType::Int64,
                    )),
                    distinct: false,
                    name: format!("{PARTIAL_AVG_COUNT_COLUMN}_merged"),
                    data_type: DataType::Int64,
                });
                needs_avg_projection = true;
                column += 2;
            }
        }
    }
    let mut schema_fields = spec
        .keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            arrow::datatypes::Field::new(format!("pylon_key_{index}"), key.data_type(), true)
        })
        .collect::<Vec<_>>();
    for agg in &merge_aggs {
        schema_fields.push(arrow::datatypes::Field::new(
            agg.name.clone(),
            agg.data_type.clone(),
            true,
        ));
    }
    let merge_schema = Arc::new(Schema::new(schema_fields));
    let post_projection = if needs_avg_projection {
        let mut exprs = Vec::new();
        for (index, key) in spec.keys.iter().enumerate() {
            exprs.push(Expr::column(
                index,
                &format!("pylon_key_{index}"),
                key.data_type(),
            ));
        }
        let mut merge_column = spec.keys.len();
        for agg in &spec.aggs {
            match agg.func {
                AggFunc::Avg => {
                    let sum_column = merge_column;
                    let count_column = merge_column + 1;
                    let sum_type = avg_sum_type(agg);
                    let sum_expr = Expr::column(
                        sum_column,
                        format!("{PARTIAL_AVG_SUM_COLUMN}_merged").as_str(),
                        sum_type.clone(),
                    );
                    let count_expr = Expr::column(
                        count_column,
                        format!("{PARTIAL_AVG_COUNT_COLUMN}_merged").as_str(),
                        DataType::Int64,
                    );
                    let sum_as_f64 = match sum_type {
                        DataType::Float64 => sum_expr,
                        DataType::Int64 => Expr::Cast {
                            expr: Box::new(sum_expr),
                            to: DataType::Float64,
                        },
                        DataType::Decimal128(..) => Expr::Cast {
                            expr: Box::new(sum_expr),
                            to: DataType::Float64,
                        },
                        _ => sum_expr,
                    };
                    let count_as_f64 = Expr::Cast {
                        expr: Box::new(count_expr),
                        to: DataType::Float64,
                    };
                    let divided = Expr::Binary {
                        op: BinaryOp::Div,
                        left: Box::new(sum_as_f64),
                        right: Box::new(count_as_f64),
                        data_type: DataType::Float64,
                    };
                    exprs.push(if divided.data_type() == agg.data_type {
                        divided
                    } else {
                        Expr::Cast {
                            expr: Box::new(divided),
                            to: agg.data_type.clone(),
                        }
                    });
                    merge_column += 2;
                }
                _ => {
                    exprs.push(Expr::column(
                        merge_column,
                        agg.name.as_str(),
                        agg.data_type.clone(),
                    ));
                    merge_column += 1;
                }
            }
        }
        let output_fields = spec
            .keys
            .iter()
            .map(|key| arrow::datatypes::Field::new("placeholder", key.data_type(), true))
            .collect::<Vec<_>>();
        let output_fields = output_fields
            .into_iter()
            .enumerate()
            .map(|(index, mut field)| {
                field = arrow::datatypes::Field::new(
                    spec.keys
                        .get(index)
                        .and_then(|key| match key {
                            Expr::Column { name, .. } => Some(name.to_string()),
                            _ => None,
                        })
                        .unwrap_or_else(|| format!("key_{index}")),
                    field.data_type().clone(),
                    field.is_nullable(),
                );
                field
            })
            .collect::<Vec<_>>();
        let mut output_all = output_fields;
        for agg in &spec.aggs {
            output_all.push(arrow::datatypes::Field::new(
                agg.name.clone(),
                agg.data_type.clone(),
                true,
            ));
        }
        Some((exprs, Arc::new(Schema::new(output_all)) as SchemaRef))
    } else {
        None
    };
    MergeAggregate {
        spec: pylon_plan::AggregateSpec {
            keys,
            aggs: merge_aggs,
            schema: merge_schema,
        },
        post_projection,
    }
}
