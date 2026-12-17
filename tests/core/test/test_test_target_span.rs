/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The `TestTarget` span that buck2's built-in test runners report for each test target, and the
//! commands and results recorded under it.

use std::collections::BTreeMap;

use buck2_e2e::prelude::*;
use serde_json::Value;

/// One line of [`test_event_tree`], under the span `parent`.
struct Node {
    parent: u64,
    /// Orders the lines under one parent, since a runner's commands run concurrently.
    rank: u8,
    line: String,
}

/// The only key of a JSON object and its value: how the event log writes an enum variant.
fn variant(value: &Value) -> Option<(&str, &Value)> {
    let (name, value) = value.as_object()?.iter().next()?;
    Some((name.as_str(), value))
}

fn target_label(label: &Value) -> String {
    let label = &label["label"];
    format!(
        "{}:{}",
        label["package"].as_str().unwrap_or("?"),
        label["name"].as_str().unwrap_or("?")
    )
}

fn status_name(status: &Value) -> String {
    match status.as_u64() {
        Some(1) => "PASS".to_owned(),
        Some(2) => "FAIL".to_owned(),
        Some(3) => "SKIP".to_owned(),
        Some(4) => "OMITTED".to_owned(),
        Some(5) => "FATAL".to_owned(),
        Some(6) => "TIMEOUT".to_owned(),
        _ => status.to_string(),
    }
}

fn names(names: &Value) -> String {
    let names = names.as_array().map(Vec::as_slice).unwrap_or_default();
    let names: Vec<&str> = names.iter().filter_map(Value::as_str).collect();
    format!("[{}]", names.join(", "))
}

/// Renders the test events of the last command's event log as a tree, one event or span per
/// line, each indented under its parent span. Lines under one parent are ordered listing,
/// discovered tests, runs, results, and by name within each kind.
///
/// A `TestTarget` line ends with the non-zero counts from its end event. A run line shows the
/// process's exit code and the stdout and stderr the event log kept.
async fn test_event_tree(buck: &Buck) -> anyhow::Result<String> {
    let log = buck.log(&["show"]).await?;
    let mut spans: BTreeMap<u64, Node> = BTreeMap::new();
    let mut instants: Vec<Node> = Vec::new();
    for line in log.stdout.lines() {
        let event: Value = serde_json::from_str(line)?;
        let Some(event) = event.get("Event") else {
            continue;
        };
        let span_id = event["span_id"].as_u64().unwrap_or(0);
        let parent = event["parent_id"].as_u64().unwrap_or(0);
        let Some((phase, payload)) = variant(&event["data"]) else {
            continue;
        };
        let Some((kind, data)) = variant(&payload["data"]) else {
            continue;
        };
        match (phase, kind) {
            ("SpanStart", "TestTarget") => {
                let line = format!("TestTarget {}", target_label(&data["target_label"]));
                spans.insert(
                    span_id,
                    Node {
                        parent,
                        rank: 0,
                        line,
                    },
                );
            }
            ("SpanStart", "TestDiscovery") => {
                let line = "listing".to_owned();
                spans.insert(
                    span_id,
                    Node {
                        parent,
                        rank: 0,
                        line,
                    },
                );
            }
            ("SpanStart", "TestRun") => {
                let line = format!("run {}", names(&data["suite"]["test_names"]));
                spans.insert(
                    span_id,
                    Node {
                        parent,
                        rank: 2,
                        line,
                    },
                );
            }
            ("SpanEnd", "TestTarget") => {
                let Some(node) = spans.get_mut(&span_id) else {
                    continue;
                };
                let results = &data["results"];
                for (name, count) in [
                    ("commands", &data["commands"]),
                    ("cache_hits", &data["cache_hits"]),
                    ("reused", &data["reused"]),
                    ("pass", &results["pass"]),
                    ("fail", &results["fail"]),
                    ("skip", &results["skip"]),
                ] {
                    if count.as_u64().unwrap_or(0) != 0 {
                        node.line.push_str(&format!(" {name}={count}"));
                    }
                }
            }
            ("SpanEnd", "TestRun") => {
                let Some(node) = spans.get_mut(&span_id) else {
                    continue;
                };
                let details = &data["command_report"]["details"];
                node.line.push_str(&format!(
                    ": exit {}, stdout {}, stderr {}",
                    details["signed_exit_code"], details["stdout"], details["stderr"]
                ));
                if data["reused"].as_bool() == Some(true) {
                    node.line.push_str(" (reused)");
                }
            }
            ("SpanEnd", "SpanCancelled") => {
                if let Some(node) = spans.get_mut(&span_id) {
                    node.line.push_str(" (cancelled)");
                }
            }
            ("Instant", "TestDiscovery") => {
                if let Some(("Tests", tests)) = variant(&data["data"]) {
                    let line = format!("discovered {}", names(&tests["test_names"]));
                    instants.push(Node {
                        parent,
                        rank: 1,
                        line,
                    });
                }
            }
            ("Instant", "TestResult") => {
                let line = format!(
                    "result {}: {}",
                    data["name"].as_str().unwrap_or("?"),
                    status_name(&data["status"])
                );
                instants.push(Node {
                    parent,
                    rank: 3,
                    line,
                });
            }
            _ => {}
        }
    }

    fn render(
        parent: Option<u64>,
        depth: usize,
        spans: &BTreeMap<u64, Node>,
        instants: &[Node],
        out: &mut Vec<String>,
    ) {
        // The top level holds whatever has no test span for a parent.
        let is_child = |node: &Node| match parent {
            Some(parent) => node.parent == parent,
            None => !spans.contains_key(&node.parent),
        };
        let mut children: Vec<(&Node, Option<u64>)> = spans
            .iter()
            .filter(|(_, node)| is_child(node))
            .map(|(id, node)| (node, Some(*id)))
            .chain(
                instants
                    .iter()
                    .filter(|node| is_child(node))
                    .map(|node| (node, None)),
            )
            .collect();
        children.sort_by(|(a, _), (b, _)| (a.rank, &a.line).cmp(&(b.rank, &b.line)));
        for (node, span) in children {
            out.push(format!("{}{}", "  ".repeat(depth), node.line));
            if span.is_some() {
                render(span, depth + 1, spans, instants, out);
            }
        }
    }

    let mut out = Vec::new();
    render(None, 0, &spans, &instants, &mut out);
    Ok(out.join("\n"))
}

/// buck2 lists and runs the cases of an `InternalRunnerTestInfo` target itself. Its listing,
/// its per-case runs with their output, and its results all sit under the target's span.
#[buck_test]
async fn test_internal_runner_target_span(buck: &Buck) -> anyhow::Result<()> {
    buck.test(&[":internal"]).await.expect_failure();
    golden(
        &test_event_tree(buck).await?,
        "fixtures/internal_runner.golden.txt",
    );
    Ok(())
}

/// The open source test runner (an empty `BUCK2_TPX` selects it) runs an
/// `ExternalRunnerTestInfo` target as one process and reports the same span.
#[buck_test(env = [("BUCK2_ALLOW_INTERNAL_TEST_RUNNER_DO_NOT_USE", "1")])]
async fn test_open_source_runner_target_span(buck: &mut Buck) -> anyhow::Result<()> {
    buck.set_env("BUCK2_TPX", "");
    buck.test(&[":external"]).await?;
    golden(
        &test_event_tree(buck).await?,
        "fixtures/open_source_runner.golden.txt",
    );
    Ok(())
}

/// A second `buck2 test` on the same daemon runs the failing case again and reuses the passing
/// case's run and the listing from the first command. The reused run still has a span in the
/// second command's event log; the reused listing is only counted.
#[buck_test]
async fn test_run_reused_from_an_earlier_command(buck: &Buck) -> anyhow::Result<()> {
    buck.test(&[":internal"]).await.expect_failure();
    buck.test(&[":internal"]).await.expect_failure();
    golden(
        &test_event_tree(buck).await?,
        "fixtures/internal_runner_reused.golden.txt",
    );
    Ok(())
}
