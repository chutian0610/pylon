use pylon_distributed::FragmentError;
use pylon_plan::{
    PartialAggKind, PartialAggregateEnvelope, PartialAggregateRole, partial_aggregate_schema,
    partial_aggregate_spec,
};
use pylon_table::ParquetDirFormat;
use pylon_table::testing::{FixtureSpec, write_fixture_table};

fn fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    write_fixture_table(
        dir.path(),
        "t",
        FixtureSpec {
            files: 2,
            rows_per_file: 10,
        },
    )
    .unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn partial_pipeline(
    format: &ParquetDirFormat,
) -> (
    pylon_plan::Pipeline,
    pylon_plan::AggregateSpec,
    arrow::datatypes::SchemaRef,
) {
    let pipeline = pylon_plan::plan(
        "SELECT b, COUNT(DISTINCT a) AS values, COUNT(*) AS rows FROM t GROUP BY b",
        format,
    )
    .unwrap();
    let final_spec = pipeline.aggregate.clone().unwrap();
    let partial_spec = partial_aggregate_spec(&final_spec).unwrap();
    let partial_schema = partial_aggregate_schema(&final_spec).unwrap();
    let mut partial_pipeline = pipeline;
    partial_pipeline.aggregate = Some(partial_spec);
    partial_pipeline.output_schema = partial_schema.clone();
    partial_pipeline.post_aggregate_projection = None;
    (partial_pipeline, final_spec, partial_schema)
}

#[test]
fn encode_fragment_round_trips_typed_partial_aggregate() {
    let (_dir, format) = fixture();
    let (partial_pipeline, final_spec, partial_schema) = partial_pipeline(&format);

    let fragment = pylon_distributed::decode_fragment(
        &pylon_distributed::encode_fragment(&partial_pipeline, &[]).unwrap(),
    )
    .unwrap();
    let wire_spec = fragment.aggregate.as_ref().unwrap();

    assert_eq!(
        wire_spec.partial_aggregate,
        PartialAggregateEnvelope::try_from(&final_spec).unwrap()
    );
    assert_eq!(
        wire_spec
            .aggs
            .iter()
            .map(|agg| agg.partial_role)
            .collect::<Vec<_>>(),
        [
            Some(PartialAggregateRole::Output(PartialAggKind::CountDistinct)),
            Some(PartialAggregateRole::Output(PartialAggKind::Count)),
        ]
    );
    let schema_envelope = PartialAggregateEnvelope::from_schema(partial_schema.as_ref()).unwrap();
    assert_eq!(schema_envelope, Some(wire_spec.partial_aggregate.clone()));
}

#[test]
fn decode_fragment_rejects_legacy_partial_aggregate_wire_fragment() {
    let (_dir, format) = fixture();
    let (partial_pipeline, _final_spec, _partial_schema) = partial_pipeline(&format);

    let current = serde_json::from_slice::<serde_json::Value>(
        &pylon_distributed::encode_fragment(&partial_pipeline, &[]).unwrap(),
    )
    .unwrap();
    let mut legacy = current;
    let aggregate = legacy
        .get_mut("aggregate")
        .and_then(serde_json::Value::as_object_mut)
        .unwrap();
    aggregate.remove("partial_aggregate");
    for agg in aggregate
        .get_mut("aggs")
        .and_then(serde_json::Value::as_array_mut)
        .unwrap()
    {
        agg.as_object_mut().unwrap().remove("partial_role");
    }

    let error =
        pylon_distributed::decode_fragment(&serde_json::to_vec(&legacy).unwrap()).unwrap_err();
    assert!(matches!(error, FragmentError::Decode(_)), "{error}");
    assert!(error.to_string().contains("partial_aggregate"), "{error}");
}
