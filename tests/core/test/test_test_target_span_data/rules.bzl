# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is dual-licensed under either the MIT license found in the
# LICENSE-MIT file in the root directory of this source tree or the Apache
# License, Version 2.0 found in the LICENSE-APACHE file in the root directory
# of this source tree. You may select, at your option, one of the
# above-listed licenses.

# The test binary both rules run. `--list` prints the case names. Given a case
# name, it prints a line on each stream and fails the case named `fails`.
_SCRIPT = """
import sys
if sys.argv[1:] == ["--list"]:
    print("passes")
    print("fails")
else:
    case = sys.argv[1] if len(sys.argv) > 1 else "whole"
    print("stdout of " + case)
    print("stderr of " + case, file=sys.stderr)
    sys.exit(1 if case == "fails" else 0)
"""

def _parse_listing(stdout):
    return [{"filter": name, "name": name} for name in stdout.splitlines()]

def _parse_result(stdout, _stderr, exit_code):
    name = stdout.strip().removeprefix("stdout of ")
    return [{"name": name, "status": "FAIL" if exit_code else "PASS"}]

def _internal_runner_test_impl(_ctx):
    return [
        DefaultInfo(),
        InternalRunnerTestInfo(
            type = "custom",
            listing_command = ["fbpython", "-c", _SCRIPT, "--list"],
            command = ["fbpython", "-c", _SCRIPT],
            parse_test_listing = _parse_listing,
            parse_test_result = _parse_result,
        ),
    ]

# buck2 lists and runs this target's cases itself, one process per case.
internal_runner_test = rule(impl = _internal_runner_test_impl, attrs = {})

def _external_runner_test_impl(_ctx):
    return [
        DefaultInfo(),
        ExternalRunnerTestInfo(
            type = "custom",
            command = ["fbpython", "-c", _SCRIPT],
        ),
    ]

# The test runner runs this target as a single process.
external_runner_test = rule(impl = _external_runner_test_impl, attrs = {})
