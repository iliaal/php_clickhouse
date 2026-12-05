#!/usr/bin/env bash

set -Eeuo pipefail
shopt -s inherit_errexit

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
readonly SCRIPT_DIR
TEMP_DIR=$(mktemp -d)
readonly TEMP_DIR
trap 'rm -rf -- "${TEMP_DIR}"' EXIT

# The guard scans untracked source files, so give it its own Git worktree.
# Do not create a negative fixture in the developer's checkout.
unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE
git -C "${TEMP_DIR}" init -q
mkdir -- "${TEMP_DIR}/scripts"
guard_name='check-no-''seas''click.sh'
cp -- "${SCRIPT_DIR}/${guard_name}" "${TEMP_DIR}/scripts/"
guard="${TEMP_DIR}/scripts/${guard_name}"
fixture="${TEMP_DIR}/scripts/negative.php"

legacy_name='Seas''Click'
printf '<?php // unintended %s reference\n' "${legacy_name}" >"${fixture}"
if "${guard}" >"${TEMP_DIR}/negative.log" 2>&1; then
	printf '%s\n' '::error::Naming guard accepted a legacy reference in scripts/.' >&2
	exit 1
fi
if ! grep -Fqx "scripts/negative.php:1:<?php // unintended ${legacy_name} reference" \
	"${TEMP_DIR}/negative.log"; then
	cat -- "${TEMP_DIR}/negative.log" >&2
	exit 1
fi

rm -- "${fixture}"
"${guard}"
