#!/usr/bin/env bash
# publish-image.sh <repository> <commit> <directory of OCI archives> [version]
# Never moves a tag that exists. Needs crane.
set -euo pipefail
repository=$1 commit=$2 archives=$3 version=${4:-}
version=${version#v}

digest_of() {
  local answer
  if answer=$(crane digest "$repository:$1" 2>&1); then
    echo "$answer"
  elif [[ $answer != *MANIFEST_UNKNOWN* && $answer != *NAME_UNKNOWN* && $answer != *"404 Not Found"* ]]; then
    echo "cannot tell whether $repository:$1 exists: $answer" >&2
    return 1
  fi
}

manifests=()
for archive in "$archives"/*.tar; do
  layout=$(mktemp -d)
  tar -xf "$archive" -C "$layout"
  digest=$(python3 -I -c 'import json, sys; [m] = json.load(open(sys.argv[1]))["manifests"]; print(m["digest"])' "$layout/index.json")
  crane push "$layout" "$repository@$digest"
  manifests+=(--manifest "$repository@$digest")
done

published=$(digest_of "$commit")
if [[ -z $published ]]; then
  crane index append "${manifests[@]}" --tag "$repository:$commit"
  published=$(digest_of "$commit")
  echo "published $repository:$commit $published"
else
  echo "kept $repository:$commit $published"
fi

if [[ -n $version ]]; then
  existing=$(digest_of "$version")
  if [[ -z $existing ]]; then
    crane tag "$repository@$published" "$version"
    echo "published $repository:$version $published"
  elif [[ $existing != "$published" ]]; then
    echo "$repository:$version already exists and is another image: $existing" >&2
    exit 1
  else
    echo "kept $repository:$version $published"
  fi
fi
