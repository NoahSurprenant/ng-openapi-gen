#!/usr/bin/env bash
# Generates a client from every test description with the built generator (dist/), in two flavors:
# promises (the default) and observables with an NgModule. Usage: generate.sh <output directory>
set -uo pipefail
out=$1
mkdir -p "$out"
: > "$out/generation.txt"
for config in test/*.config.json; do
  name=$(basename "$config" .config.json)
  # The tests import the JSON next to them, and several configs have inputs relative to test/
  input="test/$name.json"
  if [ ! -f "$input" ]; then input="test/$(basename "$(jq -r .input "$config")")"; fi
  version=$(jq -r '.openapi // "?"' "$input" 2>/dev/null || echo '?')
  for flavor in promises observables; do
    options=(--services true --indexFile true)
    if [ "$flavor" = observables ]; then options+=(--promises false --module true); fi
    if node dist/lib/index.js -c "$config" -i "$input" -o "$out/$name/$flavor" "${options[@]}" > "$out/$name.$flavor.log" 2>&1; then
      echo "$name $flavor $version generated" >> "$out/generation.txt"
    else
      echo "$name $flavor $version failed" >> "$out/generation.txt"
      rm -rf "${out:?}/$name/$flavor"
    fi
  done
done
cat "$out/generation.txt"
