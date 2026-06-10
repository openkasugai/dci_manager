#!/bin/bash -u
die() { echo "[ERROR] $*" >&2; exit 1; }

root_dir=$(cd "$(dirname "$0")/.." && pwd)
dist_dir="${root_dir}/dist"
pushd "${root_dir}" >/dev/null || die "Failed to enter root_dir: ${root_dir}"

rm -rf "${dist_dir}/chart"

# Create Template
kubebuilder edit --plugins=helm/v1-alpha || die "kubebuilder edit failed"

# Copy YAML or tpl files in patches/chart to dist/chart, creating patches to confirm changes
find helm/patches/chart \( -name "*.yaml" -o -name "*.tpl" \) | while read -r yaml_file; do
	# Preserve relative path from helm/patches/chart
	rel_path="${yaml_file#helm/patches/chart/}"
	target_file="${dist_dir}/chart/${rel_path}"
	patch_out="helm/patches/chart/${rel_path}.patch"
	mkdir -p "$(dirname "${patch_out}")"

	# Create unified diff (handle missing target as new file)
	if [ -f "${target_file}" ]; then
		diff -u "${target_file}" "${yaml_file}" > "${patch_out}"; rc=$?
	else
		diff -u /dev/null "${yaml_file}" > "${patch_out}"; rc=$?
	fi
	if [ $rc -eq 0 ]; then
		# No differences; remove empty patch file
		rm -f "${patch_out}"
	elif [ $rc -eq 1 ]; then
		# Differences exist; keep patch
		echo "Created patch for ${rel_path} at ${patch_out}"
	else
		die "diff failed creating patch for ${rel_path} (rc=${rc})"
	fi

	# Copy YAML into dist preserving directory structure
	mkdir -p "$(dirname "${target_file}")"
	cp -f "${yaml_file}" "${target_file}" || die "Failed to copy ${yaml_file} to ${target_file}"
done

# Create package
helm package "${dist_dir}/chart" --destination "${dist_dir}" || die "helm package failed"

popd
