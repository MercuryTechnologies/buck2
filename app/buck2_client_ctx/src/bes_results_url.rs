/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The `[bes] results_url` the console prints a command's Build URL from. The Build Event
//! Service stream itself is the event forwarding helper's (`buck2-bes-forwarder`), which reads
//! the rest of `[bes]`; the client reads only this key, to name the page the stream lands on.

use buck2_common::invocation_paths::InvocationPaths;

#[cfg(not(fbcode_build))]
pub fn bes_results_url(paths: Option<&InvocationPaths>) -> Option<String> {
    match read_bes_results_url(paths) {
        Ok(url) => url,
        Err(e) => {
            tracing::warn!("Failed to read `bes.results_url`: {:#}", e);
            None
        }
    }
}

#[cfg(fbcode_build)]
pub fn bes_results_url(_paths: Option<&InvocationPaths>) -> Option<String> {
    None
}

#[cfg(not(fbcode_build))]
fn read_bes_results_url(paths: Option<&InvocationPaths>) -> buck2_error::Result<Option<String>> {
    use buck2_common::legacy_configs::cells::BuckConfigBasedCells;
    use buck2_common::legacy_configs::key::BuckconfigKeyRef;

    let Some(paths) = paths else {
        return Ok(None);
    };
    let fs = paths.project_root();
    let legacy_cells =
        futures::executor::block_on(BuckConfigBasedCells::parse_with_config_args(fs, &[]))?;
    let cells = &legacy_cells.cell_resolver;
    let root_config =
        futures::executor::block_on(legacy_cells.parse_single_cell(cells.root_cell(), fs))?;
    Ok(root_config
        .get(BuckconfigKeyRef {
            section: "bes",
            property: "results_url",
        })
        .or_else(|| {
            root_config.get(BuckconfigKeyRef {
                section: "bes",
                property: "result_url",
            })
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned))
}
