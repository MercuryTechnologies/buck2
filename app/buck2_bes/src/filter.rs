/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The events a BES stream is sent, as the in-daemon sink chose them. The forwarded stream
//! holds every event of the command, most of which a BES server has no use for.

/// The most pattern bytes one TargetPatterns event carries to the converter.
///
/// The forwarder gets every event whole: the daemon's event log is not cut as a Scribe row is
/// (`truncate_target_patterns`, 512 KiB, then `SCRIBE_MESSAGE_SIZE_LIMIT`, 1 MiB), so neither
/// limit applies on the pipe. A whole list still makes one Bazel event of all its patterns, and
/// a build of `@targets` in lab's CI had 80,699 of them, about 5 MB, more than a Build Event
/// Service takes in one request: gRPC servers refuse a message over 4 MiB by default. So the
/// converter is given a long list in runs of patterns, each far under that.
const TARGET_PATTERNS_CHUNK_BYTES: usize = 256 * 1024;

/// A TargetPatterns event whose patterns are more than `TARGET_PATTERNS_CHUNK_BYTES`, as events
/// that each carry a run of them, in order; `None` for any other event.
pub fn split_target_patterns(event: &buck2_data::BuckEvent) -> Option<Vec<buck2_data::BuckEvent>> {
    use buck2_data::buck_event::Data;
    use buck2_data::instant_event::Data as Instant;

    let Some(Data::Instant(instant)) = &event.data else {
        return None;
    };
    let Some(Instant::TargetPatterns(parsed)) = &instant.data else {
        return None;
    };
    let bytes: usize = parsed.target_patterns.iter().map(|p| p.value.len()).sum();
    if bytes <= TARGET_PATTERNS_CHUNK_BYTES {
        return None;
    }
    let mut chunks = Vec::new();
    let mut chunk = Vec::new();
    let mut chunk_bytes = 0;
    for pattern in &parsed.target_patterns {
        if !chunk.is_empty() && chunk_bytes + pattern.value.len() > TARGET_PATTERNS_CHUNK_BYTES {
            chunks.push(std::mem::take(&mut chunk));
            chunk_bytes = 0;
        }
        chunk_bytes += pattern.value.len();
        chunk.push(pattern.clone());
    }
    if !chunk.is_empty() {
        chunks.push(chunk);
    }
    Some(
        chunks
            .into_iter()
            .map(|target_patterns| buck2_data::BuckEvent {
                data: Some(Data::Instant(buck2_data::InstantEvent {
                    data: Some(Instant::TargetPatterns(buck2_data::ParsedTargetPatterns {
                        target_patterns,
                    })),
                })),
                ..event.clone()
            })
            .collect(),
    )
}

pub fn should_send_event_data(
    data: &buck2_data::buck_event::Data,
    upload_successful_action_events: bool,
    preserve_bazel_logs: bool,
) -> bool {
    use buck2_data::buck_event::Data;

    match data {
        Data::SpanStart(s) => {
            use buck2_data::span_start_event::Data;

            match &s.data {
                Some(Data::Command(..)) => true,
                // Buck2->BuildBuddy OSS integration needs this to capture
                // metadata sourced from buckconfigs.
                Some(Data::CommandCritical(..)) => true,
                // Buck2->BuildBuddy target mapping uses analysis start to
                // synthesize target configured events.
                Some(Data::Analysis(..)) => true,
                Some(
                    Data::ActionExecution(..)
                    | Data::AnalysisStage(..)
                    | Data::CacheUpload(..)
                    | Data::DepFileUpload(..)
                    | Data::ExecutorStage(..)
                    | Data::Load(..)
                    | Data::Materialization(..)
                    | Data::RemoteRequest(..)
                    | Data::ReUpload(..),
                ) if preserve_bazel_logs => true,
                None => false,
                _ => false,
            }
        }
        Data::SpanEnd(s) => {
            use buck2_data::span_end_event::Data;

            match &s.data {
                Some(Data::Command(..)) => true,
                Some(Data::ActionExecution(a)) => {
                    if preserve_bazel_logs {
                        return true;
                    }
                    should_send_action_execution(a, upload_successful_action_events)
                }
                // The command profile's action stages and remote requests, which a Bazel stream's
                // converter draws as the action's children.
                Some(
                    Data::AnalysisStage(..)
                    | Data::ExecutorStage(..)
                    | Data::RemoteRequest(..)
                    | Data::ReUpload(..),
                ) if preserve_bazel_logs => true,
                Some(Data::Analysis(..)) => preserve_bazel_logs || !false,
                Some(Data::Load(..)) => true,
                Some(Data::CacheUpload(..)) => true,
                Some(Data::DepFileUpload(..)) => true,
                Some(Data::Materialization(..)) => true,
                Some(Data::TestDiscovery(..)) => true,
                Some(Data::TestRun(..)) => true,
                None => false,
                _ => false,
            }
        }
        Data::Instant(i) => {
            use buck2_data::instant_event::Data;

            match i.data {
                Some(Data::BuildGraphInfo(..)) => true,
                // Required by BuildBuddy Buck2 mapping for target/test
                // details and invocation metadata.
                Some(Data::TestDiscovery(..)) => true,
                Some(Data::TestResult(..)) => true,
                // The Bazel converter holds a test run's TestResult and TestSummary until the
                // run's per-test results arrive, and sends whatever is held at this one.
                Some(Data::EndOfTestResults(..)) => true,
                Some(Data::TargetPatterns(..)) => true,
                Some(Data::TargetCfg(..)) => true,
                Some(Data::CommandOptions(..)) => true,
                Some(Data::VersionControlRevision(..)) => true,
                Some(Data::BuckconfigInputValues(..)) => true,
                // Required for BuildBuddy build log rendering.
                Some(Data::ConsoleMessage(..)) => true,
                Some(Data::ConsoleWarning(..)) => true,
                Some(Data::StreamingOutput(..)) => true,
                Some(Data::ActionError(..)) => true,
                // The Bazel converter turns each into a BES Fetch, which BuildBuddy lists on an
                // invocation's Fetch tab; without it here the converter never sees one.
                Some(Data::ExternalResourceFetch(..)) => true,
                Some(Data::DiceStateSnapshot(..)) if preserve_bazel_logs => true,
                Some(Data::RageResult(..)) => true,
                Some(Data::ReSession(..)) => true,
                Some(Data::StructuredError(..)) => true,
                Some(Data::PersistEventLogSubprocess(..)) => true,
                Some(Data::CleanStaleResult(..)) => true,
                Some(Data::ConfigurationCreated(..)) => true,
                Some(Data::DetailedAggregatedMetrics(..)) => true,
                Some(Data::ResourceControlEvent(..)) => true,
                Some(Data::ActionDigestTrace(..)) => true,
                None => false,
                _ => false,
            }
        }
        Data::Record(r) => {
            use buck2_data::record_event::Data;

            match r.data {
                Some(Data::InvocationRecord(..)) => true,
                Some(Data::BuildGraphStats(..)) => true,
                None => false,
            }
        }
    }
}
fn should_send_action_execution(
    action: &buck2_data::ActionExecutionEnd,
    upload_successful_action_events: bool,
) -> bool {
    use buck2_data::ActionExecutionKind;

    if action.failed {
        return true;
    }

    if !upload_successful_action_events {
        return false;
    }

    match ActionExecutionKind::try_from(action.execution_kind) {
        // Those kinds are not used in downstreams.
        Ok(ActionExecutionKind::Simple) => false,
        Ok(ActionExecutionKind::Deferred) => false,
        Ok(ActionExecutionKind::NotSet) => false,
        _ => !matches!((action_has_cache_hit(action), false), (true, true)),
    }
}
fn action_has_cache_hit(action: &buck2_data::ActionExecutionEnd) -> bool {
    for details in action.commands.iter().filter_map(|e| e.details.as_ref()) {
        if get_is_cache_hit(details) {
            return true;
        }
    }
    false
}
fn get_is_cache_hit(details: &buck2_data::CommandExecutionDetails) -> bool {
    use buck2_data::command_execution_kind::Command::RemoteCommand;

    details
        .command_kind
        .as_ref()
        .and_then(|v| {
            v.command.as_ref().map(|v| match v {
                RemoteCommand(remote) => remote.cache_hit,
                _ => false,
            })
        })
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target_patterns_event(patterns: &[String]) -> buck2_data::BuckEvent {
        buck2_data::BuckEvent {
            trace_id: "trace".to_owned(),
            data: Some(buck2_data::buck_event::Data::Instant(
                buck2_data::InstantEvent {
                    data: Some(buck2_data::instant_event::Data::TargetPatterns(
                        buck2_data::ParsedTargetPatterns {
                            target_patterns: patterns
                                .iter()
                                .map(|value| buck2_data::TargetPattern {
                                    value: value.clone(),
                                })
                                .collect(),
                        },
                    )),
                },
            )),
            ..Default::default()
        }
    }

    fn patterns_of(event: &buck2_data::BuckEvent) -> Vec<String> {
        match &event.data {
            Some(buck2_data::buck_event::Data::Instant(buck2_data::InstantEvent {
                data: Some(buck2_data::instant_event::Data::TargetPatterns(parsed)),
            })) => parsed
                .target_patterns
                .iter()
                .map(|p| p.value.clone())
                .collect(),
            other => panic!("not a TargetPatterns event: {other:?}"),
        }
    }

    #[test]
    fn a_long_pattern_list_reaches_the_converter_whole_in_parts() {
        // The size of lab CI's `buck2 build @targets` on 2026-12-04.
        let patterns: Vec<String> = (0..80_699)
            .map(|i| format!("mwb//src/Mercury/Some/Module/Path{i:05}:library_target_name"))
            .collect();
        let parts = split_target_patterns(&target_patterns_event(&patterns)).unwrap();
        assert!(parts.len() > 1);
        let mut sent = Vec::new();
        for part in &parts {
            assert_eq!(part.trace_id, "trace");
            let bytes: usize = patterns_of(part).iter().map(String::len).sum();
            assert!(bytes <= TARGET_PATTERNS_CHUNK_BYTES);
            sent.extend(patterns_of(part));
        }
        assert_eq!(sent, patterns);
    }

    #[test]
    fn a_short_pattern_list_is_left_alone() {
        let patterns = vec!["root//pkg:a".to_owned(), "mwb//lib/...".to_owned()];
        assert!(split_target_patterns(&target_patterns_event(&patterns)).is_none());
    }

    /// BuildBuddy's Fetch tab lists the converter's Fetch events, one per ExternalResourceFetch.
    #[test]
    fn external_resource_fetches_are_sent() {
        let data = buck2_data::buck_event::Data::Instant(buck2_data::InstantEvent {
            data: Some(buck2_data::instant_event::Data::ExternalResourceFetch(
                buck2_data::ExternalResourceFetch {
                    url: "https://example.com/file".to_owned(),
                    downloader: buck2_data::ExternalResourceDownloader::HttpDownloader as i32,
                    success: true,
                },
            )),
        });
        assert!(should_send_event_data(&data, true, true));
        assert!(should_send_event_data(&data, true, false));
    }
}
