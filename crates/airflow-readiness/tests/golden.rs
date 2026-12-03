//! Golden test: every record in `reference.json` was decided by Airflow 3.4.0.

use airflow_readiness::{
    ALL_RULES, PreviousRun, Ready, TiState, TriggerRule, Verdict, Wait, evaluate_with_setups,
    is_met, is_ready, parse_rule,
};
use chrono::{DateTime, Utc};

const FIXTURE: &str = include_str!("fixtures/reference.json");
const RULE_LIMIT: usize = 10;

#[derive(Debug, serde::Deserialize)]
struct Reference<'a> {
    #[serde(borrow)]
    trigger_rule: Vec<RuleCase<'a>>,
    #[serde(borrow)]
    prev_dagrun: Vec<PrevCase<'a>>,
    #[serde(borrow)]
    not_in_retry_period: Vec<RetryCase<'a>>,
}

#[derive(Debug, serde::Deserialize)]
struct RuleCase<'a> {
    dag_id: &'a str,
    task_id: &'a str,
    rule: &'a str,
    upstream: Vec<Upstream<'a>>,
    outcome: &'a str,
}

#[derive(Debug, serde::Deserialize)]
struct Upstream<'a> {
    task_id: &'a str,
    state: Option<&'a str>,
    is_setup: bool,
}

#[derive(Debug, serde::Deserialize)]
struct PrevCase<'a> {
    dag_id: &'a str,
    task_id: &'a str,
    depends_on_past: bool,
    wait_for_downstream: bool,
    previous_run: Option<PrevRun<'a>>,
    outcome: &'a str,
}

#[derive(Debug, serde::Deserialize)]
struct PrevRun<'a> {
    task_state: Option<&'a str>,
    downstream_state: Option<&'a str>,
}

#[derive(Debug, serde::Deserialize)]
struct RetryCase<'a> {
    dag_id: &'a str,
    task_id: &'a str,
    state: Option<&'a str>,
    retry_at: Option<&'a str>,
    outcome: &'a str,
}

fn reference() -> Reference<'static> {
    serde_json::from_str(FIXTURE).expect("reference.json is valid")
}

fn verdict(outcome: &str) -> Verdict {
    match outcome {
        "ready" => Verdict::Ready,
        "not_ready" => Verdict::Waiting,
        "upstream_failed" => Verdict::UpstreamFailed,
        "skipped" => Verdict::Skipped,
        other => panic!("unknown trigger-rule outcome {other:?}"),
    }
}

fn timestamp(raw: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(raw)
        .expect("fixture timestamp is RFC 3339")
        .with_timezone(&Utc)
}

#[test]
fn golden_trigger_rule_matrix() {
    let reference = reference();
    let mut seen_rules = std::collections::BTreeSet::new();
    let mut passed = 0usize;
    let mut failed = 0usize;
    let mut failures = Vec::new();

    for case in &reference.trigger_rule {
        seen_rules.insert(case.rule);
        let rule = parse_rule(case.rule).unwrap_or_else(|| {
            panic!(
                "{} {}: unknown rule {:?}",
                case.dag_id, case.task_id, case.rule
            )
        });
        let states: Vec<Option<&str>> = case
            .upstream
            .iter()
            .map(|upstream| upstream.state)
            .collect();
        let setups: Vec<Option<&str>> = case
            .upstream
            .iter()
            .filter(|upstream| upstream.is_setup)
            .map(|upstream| upstream.state)
            .collect();
        let actual = evaluate_with_setups(rule, &states, &setups);
        let expected = verdict(case.outcome);
        if rule != TriggerRule::AllDoneSetupSuccess || setups.is_empty() {
            assert_eq!(
                is_met(rule, &states),
                expected == Verdict::Ready,
                "{} {} rule={} states={states:?}",
                case.dag_id,
                case.task_id,
                case.rule
            );
        }
        if actual == expected {
            passed += 1;
        } else {
            failed += 1;
            if failures.len() < RULE_LIMIT {
                let task_ids: Vec<&str> = case
                    .upstream
                    .iter()
                    .map(|upstream| upstream.task_id)
                    .collect();
                failures.push(format!(
                    "{} {} rule={} upstream={:?} states={:?} setups={:?}: expected {:?}, got {:?}",
                    case.dag_id,
                    case.task_id,
                    case.rule,
                    task_ids,
                    states,
                    setups,
                    expected,
                    actual
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "{failed} failures:\n{}",
        failures.join("\n")
    );
    assert_eq!(
        seen_rules.len(),
        ALL_RULES.len(),
        "fixture covers {} of {} rules: {seen_rules:?}",
        seen_rules.len(),
        ALL_RULES.len()
    );
    assert_eq!(passed, reference.trigger_rule.len());
    assert!(passed > 7_000, "only {passed} trigger-rule cases");
}

#[test]
fn golden_previous_dagrun() {
    let reference = reference();
    let mut passed = 0usize;
    let mut failed = 0usize;
    let mut failures = Vec::new();

    for case in &reference.prev_dagrun {
        let previous = case.previous_run.as_ref().map(|previous| PreviousRun {
            task_state: previous.task_state,
            downstream_state: previous.downstream_state,
        });
        let mut ti = TiState::new(
            None,
            TriggerRule::AllSuccess,
            timestamp("2026-01-01T00:00:00Z"),
        );
        ti.depends_on_past = case.depends_on_past;
        ti.wait_for_downstream = case.wait_for_downstream;
        ti.previous_run = previous.as_ref();
        let actual = is_ready(&ti, &[]);
        let expected = match case.outcome {
            "ready" => Ready::Ready,
            "not_ready" => Ready::Waiting(Wait::PreviousRun),
            other => panic!("unknown previous-dagrun outcome {other:?}"),
        };
        if actual == expected {
            passed += 1;
        } else {
            failed += 1;
            if failures.len() < RULE_LIMIT {
                failures.push(format!(
                    "{} {} previous={:?}: expected {expected:?}, got {actual:?}",
                    case.dag_id, case.task_id, case.previous_run
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "{failed} failures:\n{}",
        failures.join("\n")
    );
    assert_eq!(passed, reference.prev_dagrun.len());
}

#[test]
fn golden_not_in_retry_period() {
    let reference = reference();
    let mut passed = 0usize;
    let mut failed = 0usize;
    let mut failures = Vec::new();

    for case in &reference.not_in_retry_period {
        let mut ti = TiState::new(
            case.state,
            TriggerRule::AllSuccess,
            timestamp("2026-01-01T00:00:00Z"),
        );
        ti.retry_at = case.retry_at.map(timestamp);
        let actual = is_ready(&ti, &[]);
        let expected = match case.outcome {
            "ready" => Ready::Ready,
            "not_ready" => Ready::Waiting(Wait::RetryPeriod),
            other => panic!("unknown retry-period outcome {other:?}"),
        };
        if actual == expected {
            passed += 1;
        } else {
            failed += 1;
            if failures.len() < RULE_LIMIT {
                failures.push(format!(
                    "{} {} state={:?} retry_at={:?}: expected {expected:?}, got {actual:?}",
                    case.dag_id, case.task_id, case.state, case.retry_at
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "{failed} failures:\n{}",
        failures.join("\n")
    );
    assert_eq!(passed, reference.not_in_retry_period.len());
}
