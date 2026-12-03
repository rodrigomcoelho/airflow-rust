//! Every recorded document must hash to the `dag_hash` the reference wrote.

use airflow_daghash::hash;
use serde_json::Value;

#[test]
fn hashes_all_122_documents() {
    let serialized: Vec<Value> =
        serde_json::from_str(include_str!("../../airflow-dagrow/tests/fixtures/serialized.json"))
            .expect("serialized fixture");
    let expected: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/dag-hashes.json")).expect("hash fixture");
    let expected: std::collections::HashMap<&str, &str> = expected
        .iter()
        .map(|row| {
            (
                row["dag_id"].as_str().unwrap_or_default(),
                row["dag_hash"].as_str().unwrap_or_default(),
            )
        })
        .collect();

    // Named exception: the reference's own hash of the stored document does not reproduce the
    // stored hash for the deadline DAG — the manager rewrites the definition to a fresh
    // `deadline_alert` UUID and the seed caught a document written before that rewrite.
    let deadline = "example_deadline_alert";
    let mut mismatched = Vec::new();
    let mut skipped = 0;
    for entry in &serialized {
        let dag_id = entry["dag_id"].as_str().expect("dag id");
        let actual = hash(&entry["data"]);
        if dag_id == deadline {
            skipped += 1;
            continue;
        }
        if expected.get(dag_id) != Some(&actual.as_str()) {
            mismatched.push(format!(
                "{dag_id}: {} != {}",
                expected.get(dag_id).copied().unwrap_or("<missing>"),
                actual
            ));
        }
    }
    assert!(
        mismatched.is_empty(),
        "{} of {} hashes differ: {:?}",
        mismatched.len(),
        serialized.len(),
        &mismatched[..mismatched.len().min(5)]
    );
    println!(
        "daghash: {}/{} hashes match ({skipped} deadline row skipped)",
        serialized.len() - skipped,
        expected.len()
    );
}
