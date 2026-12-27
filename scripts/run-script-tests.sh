#!/bin/sh
set -eu

scripts/tests/test_next_release_version.sh
scripts/tests/test_cargo_test.sh
scripts/tests/test_install.sh
python3 -m unittest discover -s scripts/tests -p 'test_*.py'
