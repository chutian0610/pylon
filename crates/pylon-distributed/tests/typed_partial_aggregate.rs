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

#[test]
fn encode_fragment_round_trips_typed_partial_aggregate() {
    let (_dir, format) = fixture();
    let pipeline = pylon_plan::plan(
        "SELECT b, COUNT(DISTINCT a) AS values, COUNT(*) AS rows FROM t GROUP BY b",
        &format,
    )
    .unwrap();
    let final_spec = pipeline.aggregate.clone().unwrap();
    let partial_spec = partial_aggregate_spec(&final_spec).unwrap();
    let partial_schema = partial_aggregate_schema(&final_spec).unwrap();
    let mut partial_pipeline = pipeline;
    partial_pipeline.aggregate = Some(partial_spec.clone());
    partial_pipeline.output_schema = partial_schema.clone();
    partial_pipeline.post_aggregate_projection = None;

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
