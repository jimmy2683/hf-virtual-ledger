#!/bin/bash
#
# Copyright the Hyperledger Fabric contributors. All rights reserved.
#
# SPDX-License-Identifier: Apache-2.0
#

# Regenerates the Virtual Ledger fork of fabric-protos-go-apiv2.
#
# The modified .proto files live in third_party/fabric-protos-vl. They are laid
# over hyperledger/fabric-protos at FABRIC_PROTOS_TAG and compiled with buf,
# using upstream's buf.gen.yaml managed options and only the Go plugin, into
# third_party/fabric-protos-go-apiv2.
#
# Requires buf and protoc-gen-go (v1.34.2, matching the vendored files) on PATH.
# With unmodified sources this toolchain reproduces the upstream files byte for
# byte; see docs/virtual-ledger/DESIGN.md, section 8.

set -euo pipefail

FABRIC_PROTOS_TAG="${FABRIC_PROTOS_TAG:-v0.3.7}"
PROTOC_GEN_GO_VERSION="v1.34.2"

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
overlay_dir="${repo_root}/third_party/fabric-protos-vl"
out_dir="${repo_root}/third_party/fabric-protos-go-apiv2"

for tool in buf protoc-gen-go git python3; do
    command -v "${tool}" >/dev/null || { echo "missing required tool: ${tool}" >&2; exit 1; }
done
if ! protoc-gen-go --version 2>&1 | grep -q "${PROTOC_GEN_GO_VERSION}"; then
    echo "protoc-gen-go ${PROTOC_GEN_GO_VERSION} is required" >&2
    exit 1
fi

work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

src_dir="${FABRIC_PROTOS_DIR:-}"
if [[ -z "${src_dir}" ]]; then
    src_dir="${work_dir}/fabric-protos"
    git clone -q --depth 1 --branch "${FABRIC_PROTOS_TAG}" https://github.com/hyperledger/fabric-protos "${src_dir}"
else
    cp -r "${src_dir}" "${work_dir}/fabric-protos"
    src_dir="${work_dir}/fabric-protos"
fi

# Lay the modified sources over upstream and collect their paths
changed=()
while IFS= read -r -d '' file; do
    rel="${file#"${overlay_dir}/"}"
    cp "${file}" "${src_dir}/${rel}"
    changed+=(--path "${rel}")
done < <(find "${overlay_dir}" -name '*.proto' -print0)

# Upstream template, managed options only, Go plugin only
python3 - "${src_dir}/buf.gen.yaml" "${work_dir}/buf.gen.go.yaml" "${out_dir}" <<'EOF'
import sys
managed = open(sys.argv[1]).read().split("plugins:")[0]
plugin = "plugins:\n  - local: protoc-gen-go\n    out: " + sys.argv[3] + "\n    opt: paths=source_relative\n"
open(sys.argv[2], "w").write(managed + plugin)
EOF

cd "${src_dir}"
buf generate --template "${work_dir}/buf.gen.go.yaml" "${changed[@]}"
echo "Regenerated $(( ${#changed[@]} / 2 )) proto files into ${out_dir}"
