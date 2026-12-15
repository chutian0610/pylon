use std::sync::Arc;

use arrow::array::{ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::batch_memory_size;

#[test]
fn sliced_string_memory_is_logical_not_underlying_buffer() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Utf8,
        false,
    )]));
    let values = vec!["a".repeat(1_000), "b".repeat(1_000), "c".repeat(1_000)];
    let array = StringArray::from(values);
    let full: ArrayRef = Arc::new(array.clone());
    let full_batch =
        RecordBatch::try_new(schema.clone(), vec![full]).expect("full batch should be valid");
    let sliced: ArrayRef = Arc::new(array.slice(1, 1));
    let sliced_batch =
        RecordBatch::try_new(schema.clone(), vec![sliced]).expect("sliced batch should be valid");

    let full_size = batch_memory_size(&full_batch);
    let sliced_size = batch_memory_size(&sliced_batch);
    assert_eq!(full_size, 3_012);
    assert_eq!(sliced_size, 1_004);
}
