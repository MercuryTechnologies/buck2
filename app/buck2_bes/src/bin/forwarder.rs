/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! `buck2-bes-forwarder`: an event forwarding helper that publishes a command's events to a
//! Bazel Build Event Service.
//!
//! The daemon starts it for each command whose client metadata names one of the
//! `event_forwarding.trigger_client_metadata` keys, and writes it the command's event log on
//! standard input (see `buck2_event_forwarding`). It reads the header, appends every message
//! it reads to the command's spool (`buck2_bes::spool`), and a sender streams the spool's events
//! to the server as they arrive (`buck2_bes::bes_client`). Reading never waits on the server, so
//! the daemon is never held up and nothing is dropped short of the spool's disk cap,
//! `[bes] spool_max_bytes`. Once the input closes the helper waits for the server to
//! acknowledge the stream, then exits. The daemon kills a helper 300 seconds after the input
//! closes, so the wait is bounded below that.
//!
//! The settings are the project's `[bes]` buckconfig, read with buck2's own loader in the
//! project root the daemon starts the helper in, with the command's `-c` and `--config-file`
//! from the header's command line applied; see `buck2_bes::config`. These variables, from the
//! daemon's environment, win over the buckconfig when set:
//!
//! - `BUCK2_BES_BACKEND`: the server, as `grpc://host:port` or `grpcs://host:port`.
//! - `BUCK2_BES_HEADERS`: request headers, one `NAME=VALUE` per line, with `$VAR` and `${VAR}`
//!   expanded from the environment.
//! - `BUCK2_BES_TLS_CA_CERTS`: a PEM file of the certificates a `grpcs://` server's chain must
//!   lead to, relative to the project root.
//! - `BUCK2_BES_EVENT_FORMAT`: `bazel` or `buck`.
//!
//! and these only say where the helper writes:
//!
//! - `BUCK2_BES_FORWARDER_LOG_DIR`: where the helper writes one summary (`<trace id>.json`) and
//!   one log (`<trace id>.log`) per command, by default `buck-out/v2/log/bes-forwarder`. The
//!   daemon discards the helper's standard error, so the log holds what it would have said. The
//!   spool is written there too, as `<trace id>.spool.pb`, and removed when the helper exits.
//! - `BUCK2_BES_FORWARDER_TEE`: when set, the spool is written there instead, as
//!   `<trace id>.pb`, and kept: a log `buck2 log` commands read. It is written even when the
//!   stream is off.
//!
//! A client metadata entry whose key starts with `bes_meta_` becomes build metadata on the
//! stream, under the rest of the key in upper case: `--client-metadata bes_meta_role=CI` sends
//! `ROLE=CI`, the key BuildBuddy reads. Client metadata keys are snake_case, and BuildBuddy's
//! build metadata keys are upper case.

use std::fs;
use std::io;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use buck2_bes::bes_client::BesClient;
use buck2_bes::bes_client::ends_the_command;
use buck2_bes::config::EnvOverrides;
use buck2_bes::config::Resolved;
use buck2_bes::config::config_args_from_argv;
use buck2_bes::config::load_root_config;
use buck2_bes::config::project_root;
use buck2_bes::config::resolve;
use buck2_bes::spool::DEFAULT_SPOOL_MAX_BYTES;
use buck2_bes::spool::SpoolWriter;
use buck2_cli_proto::command_progress::Progress;
use prost::Message as _;

/// Below the 300 seconds after which the daemon kills a helper whose input closed.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(240);

struct Paths {
    log_dir: PathBuf,
    tee_dir: Option<PathBuf>,
}

fn paths() -> Paths {
    Paths {
        log_dir: std::env::var_os("BUCK2_BES_FORWARDER_LOG_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("buck-out/v2/log/bes-forwarder")),
        tee_dir: std::env::var_os("BUCK2_BES_FORWARDER_TEE").map(PathBuf::from),
    }
}

/// Reads one length-delimited message, or `None` at the end of the input. A frame cut short,
/// as the daemon leaves it when it gives up on writing the result, also ends the input.
fn read_delimited(input: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    let mut len: u64 = 0;
    let mut shift = 0;
    loop {
        let mut byte = [0u8; 1];
        match input.read(&mut byte) {
            Ok(0) => return Ok(None),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) if shift == 0 => return Ok(None),
            Err(e) => return Err(e),
        }
        len |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "varint too long",
            ));
        }
    }
    let mut buf = vec![0u8; len as usize];
    match input.read_exact(&mut buf) {
        Ok(()) => Ok(Some(buf)),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
        Err(e) => Err(e),
    }
}

#[derive(Default)]
struct Summary {
    trace_id: String,
    command_line: Vec<String>,
    client_metadata: Vec<(String, String)>,
    config_args: Vec<String>,
    events: u64,
    events_offered: u64,
    result: Option<String>,
    bes: String,
    results_url: Option<String>,
    spool: Option<String>,
    spool_max_bytes: u64,
    spooled_messages: u64,
    spooled_bytes: u64,
    /// Messages, and their bytes, the spool left out once it reached `spool_max_bytes`.
    not_spooled_messages: u64,
    not_spooled_bytes: u64,
    bes_events: u64,
    bes_events_acked: u64,
    acked_spool_offset: u64,
    attempts: u64,
    other_invocation_events: u64,
    artifacts_uploaded: u64,
    artifacts_failed: u64,
    drain_complete: Option<bool>,
    unacked_events: Option<u64>,
    elapsed_ms: u128,
    error: Option<String>,
    /// What the helper would print, one line each; the daemon discards its standard error.
    log: Vec<String>,
}

impl Summary {
    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "trace_id": self.trace_id,
            "command_line": self.command_line,
            "client_metadata": self.client_metadata.iter().map(|(k, v)| serde_json::json!({"key": k, "value": v})).collect::<Vec<_>>(),
            "config_args": self.config_args,
            "events": self.events,
            "events_offered": self.events_offered,
            "result": self.result,
            "bes": self.bes,
            "results_url": self.results_url,
            "spool": self.spool,
            "spool_max_bytes": self.spool_max_bytes,
            "spooled_messages": self.spooled_messages,
            "spooled_bytes": self.spooled_bytes,
            "not_spooled_messages": self.not_spooled_messages,
            "not_spooled_bytes": self.not_spooled_bytes,
            "bes_events": self.bes_events,
            "bes_events_acked": self.bes_events_acked,
            "acked_spool_offset": self.acked_spool_offset,
            "attempts": self.attempts,
            "other_invocation_events": self.other_invocation_events,
            "artifacts_uploaded": self.artifacts_uploaded,
            "artifacts_failed": self.artifacts_failed,
            "drain_complete": self.drain_complete,
            "unacked_events": self.unacked_events,
            "elapsed_ms": self.elapsed_ms,
            "error": self.error,
        })
    }

    fn say(&mut self, line: String) {
        let line = line.replace('\n', " ");
        eprintln!("buck2-bes-forwarder: {line}");
        self.log.push(line);
    }
}

fn result_kind(result: &buck2_cli_proto::CommandResult) -> String {
    use buck2_cli_proto::command_result::Result as R;
    match &result.result {
        Some(R::Error(_)) => "error".to_owned(),
        Some(R::BuildResponse(r)) => format!("build_response errors={}", r.errors.len()),
        Some(R::TestResponse(r)) => format!(
            "test_response executor_exit_code={} build_errors={}",
            r.executor_exit_code,
            r.build_errors.len()
        ),
        Some(_) => "other".to_owned(),
        None => "empty".to_owned(),
    }
}

/// Without a client, `summary.bes` holds the one line that says why. With one, `summary`'s
/// `spool_max_bytes` is the command's.
fn client_for(
    summary: &mut Summary,
    header: &buck2_data::Invocation,
    rt: &tokio::runtime::Runtime,
) -> Option<BesClient> {
    let root = match project_root() {
        Ok(root) => root,
        Err(e) => {
            summary.bes = format!("BES off: the helper's working directory: {e}");
            return None;
        }
    };
    let working_dir = if header.working_dir.is_empty() {
        root.clone()
    } else {
        PathBuf::from(&header.working_dir)
    };
    let args = config_args_from_argv(&header.command_line_args, &working_dir);
    summary.config_args = args
        .overrides
        .iter()
        .map(|o| o.config_override.clone())
        .collect();
    for line in &args.not_honoured {
        summary.say(format!("not applied: {line}"));
    }
    let config = match rt.block_on(load_root_config(&root, &args.overrides)) {
        Ok(config) => config,
        Err(e) => {
            summary.bes = format!(
                "BES off: reading the buckconfig of {}: {e:#}",
                root.display()
            );
            return None;
        }
    };
    let resolved = match resolve(&config, &EnvOverrides::from_env(), |name| {
        std::env::var(name).ok()
    }) {
        Ok(resolved) => resolved,
        Err(e) => {
            summary.bes = format!("BES off: {e:#}");
            return None;
        }
    };
    let (mut bes, results_url) = match resolved {
        Resolved::On {
            config,
            results_url,
        } => (*config, results_url),
        Resolved::Off(reason) => {
            summary.bes = reason;
            return None;
        }
    };
    bes.build_metadata
        .extend(summary.client_metadata.iter().filter_map(|(k, v)| {
            k.strip_prefix("bes_meta_")
                .filter(|k| !k.is_empty())
                .map(|k| (k.to_ascii_uppercase(), v.clone()))
        }));
    summary.bes = bes.bes_backend.clone().unwrap_or_default();
    summary.spool_max_bytes = bes.spool_max_bytes;
    summary.results_url = results_url.map(|url| format!("{url}{}", summary.trace_id));
    // SAFETY: called once, before any thread of this process but the runtime's starts.
    let fb = unsafe { fbinit::perform_init() };
    match BesClient::new(fb, bes) {
        Ok(client) => Some(client),
        Err(e) => {
            summary.bes = format!("BES off: starting the client: {e:#}");
            None
        }
    }
}

fn run(summary: &mut Summary, paths: &Paths) -> Result<(), String> {
    let stdin = io::stdin().lock();
    let mut decoder = zstd::stream::read::Decoder::new(stdin).map_err(|e| e.to_string())?;

    let header_bytes = read_delimited(&mut decoder)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "the input ended before its header".to_owned())?;
    let header =
        buck2_data::Invocation::decode(header_bytes.as_slice()).map_err(|e| e.to_string())?;
    summary.trace_id = header.trace_id.clone().unwrap_or_default();
    summary.command_line = header.command_line_args.clone();
    summary.client_metadata = header
        .client_metadata
        .iter()
        .map(|m| (m.key.clone(), m.value.clone()))
        .collect();

    // The sender's tasks run on the runtime's threads while this one reads the input.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    summary.spool_max_bytes = DEFAULT_SPOOL_MAX_BYTES;
    let mut client = client_for(summary, &header, &rt);
    if client.is_none() {
        let line = summary.bes.clone();
        summary.say(line);
    } else if let Some(url) = summary.results_url.clone() {
        summary.say(format!("streaming to {}; results at {url}", summary.bes));
    }

    let name = sanitize(&summary.trace_id);
    let keep_spool = paths.tee_dir.is_some();
    let spool_path = match &paths.tee_dir {
        Some(dir) => Some(dir.join(format!("{name}.pb"))),
        None if client.is_some() => Some(paths.log_dir.join(format!("{name}.spool.pb"))),
        None => None,
    };
    let mut spool = None;
    if let Some(path) = spool_path {
        match SpoolWriter::create(&path, &header_bytes, summary.spool_max_bytes) {
            Ok(created) => spool = Some(created),
            Err(e) => {
                let line = format!("BES off: creating the spool {}: {e}", path.display());
                if client.take().is_some() {
                    summary.bes = line.clone();
                }
                summary.say(line);
            }
        }
    }
    summary.spool = spool
        .as_ref()
        .map(|(writer, _)| writer.path().display().to_string());
    let publication = match (&client, &spool) {
        (Some(client), Some((_, source))) => {
            let _entered = rt.enter();
            Some(client.publish(source.clone(), &summary.trace_id))
        }
        _ => None,
    };

    let mut write_error_said = false;
    loop {
        let msg = match read_delimited(&mut decoder) {
            Ok(Some(m)) => m,
            Ok(None) => break,
            Err(e) => {
                summary.error = Some(format!("reading the input: {e}"));
                break;
            }
        };
        let ends = match buck2_cli_proto::CommandProgress::decode(msg.as_slice()) {
            Ok(progress) => {
                match &progress.progress {
                    Some(Progress::Event(_)) => summary.events += 1,
                    Some(Progress::Result(result)) => summary.result = Some(result_kind(result)),
                    Some(Progress::PartialResult(_)) | None => {}
                }
                ends_the_command(&progress)
            }
            Err(e) => {
                summary.error = Some(format!("decoding a message: {e}"));
                false
            }
        };
        if let Some((writer, _)) = &mut spool {
            writer.append(&msg, ends);
            if !write_error_said && let Some(e) = writer.error() {
                write_error_said = true;
                let line = e.to_owned();
                summary.say(line);
            }
        }
    }

    let source = spool.map(|(writer, source)| {
        writer.close();
        source
    });
    if let Some(source) = &source {
        let (bytes, messages) = source.spooled();
        summary.spooled_bytes = bytes;
        summary.spooled_messages = messages;
        let gap = source.not_spooled();
        summary.not_spooled_messages = gap.messages;
        summary.not_spooled_bytes = gap.bytes;
        if !gap.is_empty() {
            summary.say(format!(
                "the spool reached `bes.spool_max_bytes` ({} bytes) and left out {} messages, {} bytes; the invocation's build metadata BES_EVENTS_NOT_SPOOLED says so",
                summary.spool_max_bytes, gap.messages, gap.bytes
            ));
        }
    }

    if let Some(publication) = publication {
        let report = rt.block_on(publication.finish(DRAIN_TIMEOUT));
        summary.events_offered = report.events_offered;
        summary.bes_events = report.events;
        summary.bes_events_acked = report.acked;
        summary.acked_spool_offset = report.acked_spool_offset;
        summary.attempts = report.attempts;
        summary.other_invocation_events = report.other_invocation_events;
        summary.artifacts_uploaded = report.artifacts_uploaded;
        summary.artifacts_failed = report.artifacts_failed;
        if report.artifacts_failed > 0 {
            summary.say(format!(
                "{} files were not written to the CAS and went inline, where BuildBuddy does not show them",
                report.artifacts_failed
            ));
        }
        summary.drain_complete = Some(report.is_complete());
        summary.unacked_events = Some(report.unacked_events());
        if let Some(error) = report.error {
            if !report.complete {
                summary.error = Some(format!("streaming: {error}"));
            }
            summary.say(error);
        }
    }
    rt.shutdown_timeout(Duration::from_secs(1));
    if let Some(source) = source
        && !keep_spool
    {
        drop(fs::remove_file(source.path()));
    }
    Ok(())
}

fn sanitize(s: &str) -> String {
    let s: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if s.is_empty() {
        "unknown".to_owned()
    } else {
        s
    }
}

fn main() {
    let start = Instant::now();
    let mut summary = Summary::default();
    let paths = paths();
    if let Err(e) = run(&mut summary, &paths) {
        summary.say(e.clone());
        summary.error = Some(e);
        io::copy(&mut io::stdin().lock(), &mut io::sink()).ok();
    }
    summary.elapsed_ms = start.elapsed().as_millis();
    write_summary(&paths.log_dir, &summary);
}

fn write_summary(dir: &Path, summary: &Summary) {
    if fs::create_dir_all(dir).is_err() {
        return;
    }
    let name = sanitize(&summary.trace_id);
    drop(fs::write(
        dir.join(format!("{name}.json")),
        serde_json::to_vec_pretty(&summary.to_json()).unwrap_or_default(),
    ));
    let mut log = summary.log.join("\n");
    if !log.is_empty() {
        log.push('\n');
    }
    drop(fs::write(dir.join(format!("{name}.log")), log));
}
