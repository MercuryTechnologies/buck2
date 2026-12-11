/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! Maps the build's critical path ([`BuildGraphExecutionInfo::critical_path2`]) to OTLP spans: one
//! child span of the `buck2_build` wide event per user-improvable entry, plus path-level totals
//! that are added to `buck2_build` itself.
//!
//! Each entry span is a wide event of its own. Besides the entry's durations and its typed fields
//! (target, action category, execution kind, ...), it carries a few invocation attributes copied
//! from `buck2_build` (trace id, command, outcome, revision), so entry spans can be filtered and
//! grouped without joining them to their root.
//!
//! ## Which entries get a span
//!
//! Typical builds have on the order of a thousand critical-path entries, most of them too short to
//! matter. Only entries whose user duration or potential improvement reaches
//! [`EXPORT_THRESHOLD`] get a span. The daemon gives the entries it synthesizes (`waiting` gaps,
//! `generic_entry` overhead such as `buckd_command_init`, `compute_critical_path`) zero user and
//! potential durations, so those never get spans; they appear as gaps in the trace. The totals on
//! `buck2_build` cover every entry, including the ones without a span, and each exported span keeps
//! its index in the full path.
//!
//! ## Timing
//!
//! `start_offset_ns` counts from the daemon's command start, a monotonic `Instant` the client never
//! sees. The path's last entry (`compute_critical_path`) ends when the daemon emits the
//! `BuildGraphExecutionInfo` event, so the wall-clock origin is the event's timestamp minus that
//! entry's end offset. The error is the time the daemon spends building the event after computing
//! the path.
//!
//! ## Attribute naming
//!
//! As in [`crate::sink::otel_record`], every key is under `buck2.`. Entity fields use shared names
//! (`buck2.target.*`, `buck2.action.*`) so they mean the same thing on any span; only values
//! specific to the critical path are under `buck2.critical_path.*`.

use std::time::Duration;
use std::time::SystemTime;

use buck2_data::critical_path_entry2::Entry;
use buck2_data::critical_path_entry2::action_execution;
use buck2_data::critical_path_entry2::analysis;
use buck2_data::critical_path_entry2::dynamic_analysis;
use buck2_data::critical_path_entry2::final_materialization;
use opentelemetry::KeyValue;
use opentelemetry_semantic_conventions::attribute::VCS_REF_HEAD_REVISION;

use crate::sink::otel_record::Attrs;

/// An entry gets a span only if its user duration or its potential improvement is at least this.
pub(crate) const EXPORT_THRESHOLD: Duration = Duration::from_millis(10);

/// Attributes of the `buck2_build` span that are copied onto every entry span.
const CONTEXT_KEYS: &[&str] = &[
    "buck2.trace_id",
    "buck2.command_name",
    "buck2.isolation_dir",
    "buck2.outcome",
    "buck2.critical_path_backend",
    VCS_REF_HEAD_REVISION,
];

/// A critical-path entry, ready to export as a child of `buck2_build`.
pub(crate) struct EntrySpan {
    pub(crate) name: String,
    pub(crate) start: SystemTime,
    pub(crate) end: SystemTime,
    pub(crate) attributes: Vec<KeyValue>,
}

pub(crate) struct CriticalPathSpans {
    /// Path-level totals, to add to the `buck2_build` span.
    pub(crate) root_attributes: Vec<KeyValue>,
    /// One span per entry that passed the [`EXPORT_THRESHOLD`] filter, in path order.
    pub(crate) entries: Vec<EntrySpan>,
}

/// Map the critical path to spans.
///
/// `emitted_at` is the timestamp of the `BuildGraphExecutionInfo` event, and `root_attributes`
/// the attributes of the `buck2_build` span the entries will be children of.
pub(crate) fn critical_path_spans(
    info: &buck2_data::BuildGraphExecutionInfo,
    emitted_at: SystemTime,
    root_attributes: &[KeyValue],
) -> CriticalPathSpans {
    let path = &info.critical_path2;

    let path_duration: Duration = path.iter().map(|e| duration(e.duration.as_ref())).sum();
    // The last entry ends when the event was emitted; see the module docs.
    let origin = path
        .iter()
        .rev()
        .find_map(|e| {
            let end_offset =
                Duration::from_nanos(e.start_offset_ns?) + duration(e.total_duration.as_ref());
            emitted_at.checked_sub(end_offset)
        })
        .unwrap_or(emitted_at);

    let context: Vec<KeyValue> = root_attributes
        .iter()
        .filter(|kv| CONTEXT_KEYS.contains(&kv.key.as_str()))
        .cloned()
        .collect();

    let mut kind_totals: Vec<(&'static str, Duration, u64)> = Vec::new();
    let mut user_total = Duration::ZERO;
    let mut queue_total = Duration::ZERO;
    let mut unexported_duration = Duration::ZERO;
    let mut entries = Vec::new();

    for (index, entry) in path.iter().enumerate() {
        let entry_duration = duration(entry.duration.as_ref());
        user_total += duration(entry.user_duration.as_ref());
        queue_total += duration(entry.queue_duration.as_ref());

        let Some(data) = &entry.entry else {
            unexported_duration += entry_duration;
            continue;
        };
        let kind = kind(data);
        match kind_totals.iter_mut().find(|(k, _, _)| *k == kind) {
            Some((_, total, count)) => {
                *total += entry_duration;
                *count += 1;
            }
            None => kind_totals.push((kind, entry_duration, 1)),
        }

        match entry_span(entry, data, index, path_duration, origin, &context) {
            Some(span) => entries.push(span),
            None => unexported_duration += entry_duration,
        }
    }

    let mut a = Attrs::default();
    a.int("critical_path.entry_count", path.len());
    a.int("critical_path.exported_entry_count", entries.len());
    a.int(
        "critical_path.unexported_duration_us",
        unexported_duration.as_micros(),
    );
    a.int(
        "critical_path.export_threshold_us",
        EXPORT_THRESHOLD.as_micros(),
    );
    a.int("critical_path.user_duration_us", user_total.as_micros());
    a.int("critical_path.queue_duration_us", queue_total.as_micros());
    for (kind, total, count) in kind_totals {
        a.int(
            format!("critical_path.{kind}.duration_us"),
            total.as_micros(),
        );
        a.int(format!("critical_path.{kind}.count"), count);
    }
    a.int("build_graph.num_nodes", info.num_nodes);
    a.int("build_graph.num_edges", info.num_edges);
    let top_level_targets: Vec<(String, Duration)> = info
        .top_level_targets
        .iter()
        .filter_map(|t| {
            Some((
                configured_target_label(t.target.as_ref()?)?,
                duration(t.duration.as_ref()),
            ))
        })
        .collect();
    a.strings(
        "critical_path.top_level_targets.label",
        top_level_targets.iter().map(|(label, _)| label.clone()),
    );
    a.ints(
        "critical_path.top_level_targets.duration_us",
        top_level_targets.iter().map(|(_, d)| d.as_micros()),
    );

    CriticalPathSpans {
        root_attributes: a.into_attrs(),
        entries,
    }
}

/// The span for one entry, or `None` if the entry is filtered out or cannot be placed in time.
fn entry_span(
    entry: &buck2_data::CriticalPathEntry2,
    data: &Entry,
    index: usize,
    path_duration: Duration,
    origin: SystemTime,
    context: &[KeyValue],
) -> Option<EntrySpan> {
    let user = duration(entry.user_duration.as_ref());
    let potential = duration(entry.potential_improvement_duration.as_ref());
    if user < EXPORT_THRESHOLD && potential < EXPORT_THRESHOLD {
        return None;
    }
    let start = origin + Duration::from_nanos(entry.start_offset_ns?);
    let end = start + duration(entry.total_duration.as_ref());
    let kind = kind(data);

    let mut a = Attrs::default();
    a.string("event_type", "critical_path_entry");
    a.string("critical_path.kind", kind);
    a.int("critical_path.index", index);
    if !path_duration.is_zero() {
        a.float(
            "critical_path.fraction",
            duration(entry.duration.as_ref()).as_secs_f64() / path_duration.as_secs_f64(),
        );
    }
    a.opt_duration_us("critical_path.duration_us", entry.duration.as_ref());
    a.opt_duration_us(
        "critical_path.total_duration_us",
        entry.total_duration.as_ref(),
    );
    a.opt_duration_us(
        "critical_path.user_duration_us",
        entry.user_duration.as_ref(),
    );
    a.opt_duration_us(
        "critical_path.potential_improvement_duration_us",
        entry.potential_improvement_duration.as_ref(),
    );
    a.opt_duration_us(
        "critical_path.queue_duration_us",
        entry.queue_duration.as_ref(),
    );
    a.opt_duration_us(
        "critical_path.non_critical_path_duration_us",
        entry.non_critical_path_duration.as_ref(),
    );
    a.opt_int(
        "critical_path.start_offset_us",
        entry.start_offset_ns.map(|ns| ns / 1_000),
    );
    a.opt_bool("critical_path.was_reused", entry.was_reused);
    a.ints("span_ids", entry.span_ids.iter().copied());

    let name = entry_fields(&mut a, data, kind);

    let mut attributes = context.to_vec();
    attributes.extend(a.into_attrs());
    Some(EntrySpan {
        name,
        start,
        end,
        attributes,
    })
}

/// Add the fields specific to the entry's kind, and return the span name: the kind, qualified by
/// the action category for actions. Span names stay low-cardinality; labels and paths go only in
/// attributes.
fn entry_fields(a: &mut Attrs, data: &Entry, kind: &'static str) -> String {
    match data {
        Entry::ActionExecution(action) => {
            match &action.owner {
                Some(action_execution::Owner::TargetLabel(t)) => configured_target(a, t),
                Some(action_execution::Owner::BxlKey(k)) => bxl_key(a, k),
                Some(action_execution::Owner::AnonTarget(t)) => anon_target(a, t),
                None => {}
            }
            a.opt_string("target.rule_type", action.target_rule_type_name.clone());
            if let Ok(execution_kind) =
                buck2_data::ActionExecutionKind::try_from(action.execution_kind)
            {
                a.string("action.execution_kind", execution_kind.as_str_name());
            }
            a.opt_string("action.digest", action.action_digest.clone());
            if let Some(invalidation) = &action.invalidation_info {
                if invalidation.changed_file.is_some() {
                    a.string("action.invalidated_by", "changed_file");
                } else if invalidation.changed_any.is_some() {
                    a.string("action.invalidated_by", "changed_any");
                }
            }
            if let Some(name) = &action.name {
                a.string("action.category", name.category.clone());
                if !name.identifier.is_empty() {
                    a.string("action.identifier", name.identifier.clone());
                }
                if !name.category.is_empty() {
                    return format!("{kind} {}", name.category);
                }
            }
        }
        Entry::Analysis(entry) => {
            match &entry.target {
                Some(analysis::Target::StandardTarget(t)) => configured_target(a, t),
                None => {}
            }
            a.opt_string("target.rule_type", entry.target_rule_type_name.clone());
            a.opt_int("critical_path.part", entry.part);
        }
        Entry::AnonAnalysis(entry) => {
            if let Some(t) = &entry.anon_target {
                anon_target(a, t);
            }
            a.opt_int("critical_path.part", entry.part);
        }
        Entry::DynamicAnalysis(entry) => {
            match &entry.target {
                Some(dynamic_analysis::Target::StandardTarget(t)) => configured_target(a, t),
                None => {}
            }
            a.int("dynamic_analysis.index", entry.index);
        }
        Entry::TestExecution(test) => {
            if let Some(t) = &test.target_label {
                configured_target(a, t);
            }
            a.string("test.suite", test.suite.clone());
            a.strings("test.testcases", test.testcases.iter().cloned());
            a.opt_string("test.variant", test.variant.clone());
        }
        Entry::TestListing(test) => {
            if let Some(t) = &test.target_label {
                configured_target(a, t);
            }
            a.string("test.suite", test.suite.clone());
        }
        Entry::Install(install) => {
            a.opt_string(
                "install.installer",
                install
                    .installer_label
                    .as_ref()
                    .and_then(configured_target_label),
            );
            a.strings(
                "install.targets",
                install
                    .target_labels
                    .iter()
                    .filter_map(configured_target_label),
            );
        }
        Entry::FinalMaterialization(materialization) => {
            match &materialization.owner {
                Some(final_materialization::Owner::TargetLabel(t)) => configured_target(a, t),
                Some(final_materialization::Owner::BxlKey(k)) => bxl_key(a, k),
                Some(final_materialization::Owner::AnonTarget(t)) => anon_target(a, t),
                None => {}
            }
            a.string("materialization.path", materialization.path.clone());
        }
        Entry::Load(load) => a.string("package", load.package.clone()),
        Entry::Listing(listing) => a.string("package", listing.package.clone()),
        Entry::PageIn(page_in) => {
            a.string("page_in.key_type", page_in.key_type.clone());
            // Older entries leave `count` at its default, meaning one page-in.
            a.int("page_in.count", page_in.count.max(1));
            for (key_type, count) in &page_in.key_type_counts {
                a.int(format!("page_in.key_type_counts.{key_type}"), *count);
            }
        }
        Entry::ComputeCriticalPath(_)
        | Entry::Waiting(_)
        | Entry::GenericEntry(_)
        | Entry::EnsureTransitiveSetProjection(_) => {}
    }
    kind.to_owned()
}

/// The entry's kind: the name of its `entry` oneof field.
fn kind(data: &Entry) -> &'static str {
    match data {
        Entry::Analysis(_) => "analysis",
        Entry::ActionExecution(_) => "action_execution",
        Entry::FinalMaterialization(_) => "final_materialization",
        Entry::ComputeCriticalPath(_) => "compute_critical_path",
        Entry::Load(_) => "load",
        Entry::Listing(_) => "listing",
        Entry::GenericEntry(_) => "generic_entry",
        Entry::TestExecution(_) => "test_execution",
        Entry::TestListing(_) => "test_listing",
        Entry::Waiting(_) => "waiting",
        Entry::DynamicAnalysis(_) => "dynamic_analysis",
        Entry::EnsureTransitiveSetProjection(_) => "ensure_transitive_set_projection",
        Entry::AnonAnalysis(_) => "anon_analysis",
        Entry::PageIn(_) => "page_in",
        Entry::Install(_) => "install",
    }
}

fn duration(d: Option<&prost_types::Duration>) -> Duration {
    d.and_then(|d| Duration::try_from(*d).ok())
        .unwrap_or_default()
}

/// `package:name`, as `buck2 log critical-path` prints it without the configuration.
fn configured_target_label(t: &buck2_data::ConfiguredTargetLabel) -> Option<String> {
    let label = t.label.as_ref()?;
    Some(format!("{}:{}", label.package, label.name))
}

fn configured_target(a: &mut Attrs, t: &buck2_data::ConfiguredTargetLabel) {
    if let Some(label) = &t.label {
        a.string("target.label", format!("{}:{}", label.package, label.name));
        a.string("target.package", label.package.clone());
        a.string("target.name", label.name.clone());
    }
    if let Some(configuration) = &t.configuration {
        a.string("target.configuration", configuration.full_name.clone());
    }
}

fn anon_target(a: &mut Attrs, t: &buck2_data::AnonTarget) {
    if let Some(label) = &t.name {
        a.string(
            "target.label",
            format!("{}:{}@{}", label.package, label.name, t.hash),
        );
        a.string("target.package", label.package.clone());
        a.string("target.name", label.name.clone());
    }
    a.string("anon_target.hash", t.hash.clone());
}

fn bxl_key(a: &mut Attrs, k: &buck2_data::BxlFunctionKey) {
    if let Some(label) = &k.label {
        a.string("bxl.path", label.bxl_path.clone());
        a.string("bxl.function", label.name.clone());
    }
}

#[cfg(test)]
mod tests {
    use buck2_data::critical_path_entry2;
    use opentelemetry::Array;
    use opentelemetry::Value;

    use super::*;

    fn us(micros: u64) -> Option<prost_types::Duration> {
        Duration::from_micros(micros).try_into().ok()
    }

    fn entry(
        data: Option<Entry>,
        offset_us: u64,
        total_us: u64,
        user_us: u64,
        potential_us: Option<u64>,
    ) -> buck2_data::CriticalPathEntry2 {
        buck2_data::CriticalPathEntry2 {
            entry: data,
            start_offset_ns: Some(offset_us * 1_000),
            duration: us(total_us),
            total_duration: us(total_us),
            user_duration: us(user_us),
            potential_improvement_duration: potential_us.and_then(us),
            ..Default::default()
        }
    }

    fn target(package: &str, name: &str) -> buck2_data::ConfiguredTargetLabel {
        buck2_data::ConfiguredTargetLabel {
            label: Some(buck2_data::TargetLabel {
                package: package.to_owned(),
                name: name.to_owned(),
            }),
            configuration: Some(buck2_data::Configuration {
                full_name: "cfg#abc".to_owned(),
            }),
            execution_configuration: None,
        }
    }

    fn find<'a>(attrs: &'a [KeyValue], key: &str) -> Option<&'a Value> {
        attrs
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| &kv.value)
    }

    fn string(attrs: &[KeyValue], key: &str) -> Option<String> {
        match find(attrs, key)? {
            Value::String(s) => Some(s.as_str().to_owned()),
            _ => None,
        }
    }

    fn int(attrs: &[KeyValue], key: &str) -> Option<i64> {
        match find(attrs, key)? {
            Value::I64(i) => Some(*i),
            _ => None,
        }
    }

    /// A path shaped like a real one: daemon-synthesized entries with no user time, work entries
    /// on either side of the 10ms threshold, and a malformed entry.
    fn build_graph() -> buck2_data::BuildGraphExecutionInfo {
        let mut waiting = entry(
            Some(Entry::Waiting(critical_path_entry2::Waiting {
                category: Some("for_deps".to_owned()),
            })),
            25_000,
            100_000,
            0,
            Some(0),
        );
        // Waiting time is not critical: it is all `non_critical_path_duration`.
        waiting.duration = us(0);
        waiting.non_critical_path_duration = us(100_000);

        let mut action = entry(
            Some(Entry::ActionExecution(
                critical_path_entry2::ActionExecution {
                    name: Some(buck2_data::ActionName {
                        category: "haskell_compile".to_owned(),
                        identifier: "Foo.hs".to_owned(),
                    }),
                    owner: Some(critical_path_entry2::action_execution::Owner::TargetLabel(
                        target("root//foo", "bar"),
                    )),
                    execution_kind: buck2_data::ActionExecutionKind::Remote as i32,
                    target_rule_type_name: Some("haskell_library".to_owned()),
                    action_digest: Some("d1g3st:42".to_owned()),
                    invalidation_info: Some(buck2_data::CommandInvalidationInfo {
                        changed_file: Some(Default::default()),
                        changed_any: None,
                    }),
                },
            )),
            125_000,
            2_000_000,
            1_500_000,
            Some(9_000),
        );
        action.queue_duration = us(300_000);
        action.span_ids = vec![7, 8];
        action.was_reused = Some(false);

        let analysis = |user_us, potential_us, offset_us, total_us| {
            entry(
                Some(Entry::Analysis(critical_path_entry2::Analysis {
                    target: Some(critical_path_entry2::analysis::Target::StandardTarget(
                        target("root//foo", "bar"),
                    )),
                    target_rule_type_name: Some("haskell_library".to_owned()),
                    part: Some(1),
                })),
                offset_us,
                total_us,
                user_us,
                potential_us,
            )
        };

        buck2_data::BuildGraphExecutionInfo {
            critical_path2: vec![
                // 0: daemon overhead, never exported.
                entry(
                    Some(Entry::GenericEntry(critical_path_entry2::GenericEntry {
                        kind: "buckd_command_init".to_owned(),
                    })),
                    0,
                    5_000,
                    0,
                    Some(0),
                ),
                // 1: exported on user time alone (no potential improvement computed).
                entry(
                    Some(Entry::Load(critical_path_entry2::Load {
                        package: "root//foo".to_owned(),
                    })),
                    5_000,
                    20_000,
                    20_000,
                    None,
                ),
                // 2: waiting, never exported.
                waiting,
                // 3: exported.
                action,
                // 4: exported on potential improvement exactly at the threshold.
                analysis(9_000, Some(10_000), 2_125_000, 10_000),
                // 5: just under the threshold on both.
                analysis(9_999, None, 2_135_000, 9_999),
                // 6: malformed, skipped.
                entry(None, 2_144_999, 1_001, 1_001, None),
                // 7: ends when the event was emitted.
                entry(
                    Some(Entry::ComputeCriticalPath(
                        critical_path_entry2::ComputeCriticalPath {},
                    )),
                    2_146_000,
                    4_000,
                    0,
                    Some(0),
                ),
            ],
            num_nodes: 1234,
            num_edges: 5678,
            top_level_targets: vec![buck2_data::TopLevelTargetCriticalPath {
                target: Some(target("root//foo", "bar")),
                duration: us(2_150_000),
            }],
            ..Default::default()
        }
    }

    fn emitted_at() -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_000)
    }

    fn root_attributes() -> Vec<KeyValue> {
        vec![
            KeyValue::new("buck2.trace_id", "trace-uuid"),
            KeyValue::new("buck2.command_name", "build"),
            KeyValue::new(VCS_REF_HEAD_REVISION, "deadbeef"),
            KeyValue::new("buck2.re_session_id", "not-copied"),
        ]
    }

    #[test]
    fn exports_only_entries_at_or_over_the_threshold() {
        let spans = critical_path_spans(&build_graph(), emitted_at(), &root_attributes());
        let exported: Vec<(&str, Option<i64>)> = spans
            .entries
            .iter()
            .map(|e| {
                (
                    e.name.as_str(),
                    int(&e.attributes, "buck2.critical_path.index"),
                )
            })
            .collect();
        assert_eq!(
            exported,
            vec![
                ("load", Some(1)),
                ("action_execution haskell_compile", Some(3)),
                ("analysis", Some(4)),
            ]
        );
    }

    #[test]
    fn places_entries_from_the_event_timestamp() {
        let spans = critical_path_spans(&build_graph(), emitted_at(), &root_attributes());
        // The last entry ends at 2_150ms after the command start, which is `emitted_at`.
        let origin = emitted_at() - Duration::from_millis(2_150);
        let action = &spans.entries[1];
        assert_eq!(action.start, origin + Duration::from_millis(125));
        assert_eq!(action.end, origin + Duration::from_millis(2_125));
    }

    #[test]
    fn maps_action_entry_attributes() {
        let spans = critical_path_spans(&build_graph(), emitted_at(), &root_attributes());
        let a = &spans.entries[1].attributes;

        // Invocation context comes from the root span; other root attributes do not.
        assert_eq!(string(a, "buck2.trace_id").as_deref(), Some("trace-uuid"));
        assert_eq!(string(a, "buck2.command_name").as_deref(), Some("build"));
        assert_eq!(
            string(a, VCS_REF_HEAD_REVISION).as_deref(),
            Some("deadbeef")
        );
        assert_eq!(find(a, "buck2.re_session_id"), None);

        assert_eq!(
            string(a, "buck2.event_type").as_deref(),
            Some("critical_path_entry")
        );
        assert_eq!(
            string(a, "buck2.critical_path.kind").as_deref(),
            Some("action_execution")
        );
        assert_eq!(int(a, "buck2.critical_path.duration_us"), Some(2_000_000));
        assert_eq!(
            int(a, "buck2.critical_path.user_duration_us"),
            Some(1_500_000)
        );
        assert_eq!(
            int(a, "buck2.critical_path.potential_improvement_duration_us"),
            Some(9_000)
        );
        assert_eq!(
            int(a, "buck2.critical_path.queue_duration_us"),
            Some(300_000)
        );
        assert_eq!(int(a, "buck2.critical_path.start_offset_us"), Some(125_000));
        assert_eq!(
            find(a, "buck2.critical_path.was_reused"),
            Some(&Value::Bool(false))
        );
        assert_eq!(
            find(a, "buck2.span_ids"),
            Some(&Value::Array(Array::I64(vec![7, 8])))
        );
        match find(a, "buck2.critical_path.fraction") {
            Some(Value::F64(f)) => {
                // 2_000ms of the 2_050ms path duration.
                assert!((f - 2_000.0 / 2_050.0).abs() < 1e-9, "{f}");
            }
            other => panic!("unexpected fraction {other:?}"),
        }

        assert_eq!(
            string(a, "buck2.target.label").as_deref(),
            Some("root//foo:bar")
        );
        assert_eq!(
            string(a, "buck2.target.package").as_deref(),
            Some("root//foo")
        );
        assert_eq!(string(a, "buck2.target.name").as_deref(), Some("bar"));
        assert_eq!(
            string(a, "buck2.target.configuration").as_deref(),
            Some("cfg#abc")
        );
        assert_eq!(
            string(a, "buck2.target.rule_type").as_deref(),
            Some("haskell_library")
        );
        assert_eq!(
            string(a, "buck2.action.category").as_deref(),
            Some("haskell_compile")
        );
        assert_eq!(
            string(a, "buck2.action.identifier").as_deref(),
            Some("Foo.hs")
        );
        assert_eq!(
            string(a, "buck2.action.execution_kind").as_deref(),
            Some("ACTION_EXECUTION_KIND_REMOTE")
        );
        assert_eq!(
            string(a, "buck2.action.digest").as_deref(),
            Some("d1g3st:42")
        );
        assert_eq!(
            string(a, "buck2.action.invalidated_by").as_deref(),
            Some("changed_file")
        );
    }

    #[test]
    fn maps_analysis_entry_attributes() {
        let spans = critical_path_spans(&build_graph(), emitted_at(), &root_attributes());
        let a = &spans.entries[2].attributes;
        assert_eq!(
            string(a, "buck2.target.label").as_deref(),
            Some("root//foo:bar")
        );
        assert_eq!(int(a, "buck2.critical_path.part"), Some(1));
        assert_eq!(find(a, "buck2.action.category"), None);
    }

    #[test]
    fn totals_cover_every_entry() {
        let spans = critical_path_spans(&build_graph(), emitted_at(), &root_attributes());
        let a = &spans.root_attributes;
        assert_eq!(int(a, "buck2.critical_path.entry_count"), Some(8));
        assert_eq!(int(a, "buck2.critical_path.exported_entry_count"), Some(3));
        // generic_entry 5ms + waiting 0ms + analysis 9.999ms + malformed 1.001ms + compute 4ms.
        assert_eq!(
            int(a, "buck2.critical_path.unexported_duration_us"),
            Some(20_000)
        );
        assert_eq!(
            int(a, "buck2.critical_path.export_threshold_us"),
            Some(10_000)
        );
        assert_eq!(int(a, "buck2.critical_path.analysis.count"), Some(2));
        assert_eq!(
            int(a, "buck2.critical_path.analysis.duration_us"),
            Some(19_999)
        );
        assert_eq!(int(a, "buck2.critical_path.waiting.count"), Some(1));
        assert_eq!(int(a, "buck2.critical_path.waiting.duration_us"), Some(0));
        assert_eq!(
            int(a, "buck2.critical_path.generic_entry.duration_us"),
            Some(5_000)
        );
        assert_eq!(
            int(a, "buck2.critical_path.queue_duration_us"),
            Some(300_000)
        );
        assert_eq!(int(a, "buck2.build_graph.num_nodes"), Some(1234));
        assert_eq!(
            find(a, "buck2.critical_path.top_level_targets.label"),
            Some(&Value::Array(Array::String(vec!["root//foo:bar".into()])))
        );
        assert_eq!(
            find(a, "buck2.critical_path.top_level_targets.duration_us"),
            Some(&Value::Array(Array::I64(vec![2_150_000])))
        );
    }

    #[test]
    fn empty_path_exports_no_entries() {
        let spans = critical_path_spans(
            &buck2_data::BuildGraphExecutionInfo::default(),
            emitted_at(),
            &root_attributes(),
        );
        assert!(spans.entries.is_empty());
        assert_eq!(
            int(&spans.root_attributes, "buck2.critical_path.entry_count"),
            Some(0)
        );
    }
}
