#!/usr/bin/env bash

set -euo pipefail

HELM_BIN="${HELM:-helm}"
KUBECTL_BIN="${KUBECTL:-kubectl}"
CHART="filesystem/deploy/helm"
KUSTOMIZE_DIR="filesystem/deploy/kustomize/standalone"

assert_lines() {
	local renderer="$1"
	local rendered="$2"
	shift 2

	for line in "$@"; do
		if ! grep -Fq "$line" <<<"$rendered"; then
			echo "$renderer did not render: $line" >&2
			exit 1
		fi
	done
}

health_args=(
	--set-string events.fsHealthPodIdentifier=pod-a
	--set-string events.fsHealthPVCNamespace=llm-d-cache
	--set-string events.fsHealthPVCName=kv-cache-pvc
	--set events.fsHealthProbeIntervalSeconds=15
	--set events.fsHealthProbeTimeoutSeconds=2
	--set events.fsHealthResetTimeoutSeconds=45
)

helm_expected=(
	'FS_HEALTH_POD_IDENTIFIER: "pod-a"'
	'FS_HEALTH_PVC_NAMESPACE: "llm-d-cache"'
	'FS_HEALTH_PVC_NAME: "kv-cache-pvc"'
	'FS_HEALTH_PROBE_INTERVAL_SECONDS: "15"'
	'FS_HEALTH_PROBE_TIMEOUT_SECONDS: "2"'
	'FS_HEALTH_RESET_TIMEOUT_SECONDS: "45"'
)

standalone_rendered="$(
	"$HELM_BIN" template kv-cache-evictor "$CHART" \
		--namespace llm-d-cache "${health_args[@]}"
)"
assert_lines "Helm standalone" "$standalone_rendered" "${helm_expected[@]}"

sidecar_rendered="$(
	"$HELM_BIN" template kv-cache-evictor "$CHART" \
		--namespace llm-d-cache \
		--set mode=sidecar \
		--set sidecar.volumeName=cache-storage \
		"${health_args[@]}"
)"
assert_lines "Helm sidecar" "$sidecar_rendered" "${helm_expected[@]}"

kustomize_expected=(
	'FS_HEALTH_POD_IDENTIFIER: SHARED_STORAGE'
	'FS_HEALTH_PVC_NAMESPACE: ""'
	'FS_HEALTH_PVC_NAME: ""'
	'FS_HEALTH_PROBE_INTERVAL_SECONDS: "30.0"'
	'FS_HEALTH_PROBE_TIMEOUT_SECONDS: "5.0"'
	'FS_HEALTH_RESET_TIMEOUT_SECONDS: "300.0"'
)

kustomize_rendered="$("$KUBECTL_BIN" kustomize "$KUSTOMIZE_DIR")"
assert_lines "Kustomize standalone" "$kustomize_rendered" "${kustomize_expected[@]}"
