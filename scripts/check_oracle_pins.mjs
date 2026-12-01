#!/usr/bin/env node
// Fail when the oracle pins and the committed recordings disagree.
//
// Why: a recording is evidence only if you can say which engine produced it. The manifest
// names the live lane (2.0.1, native C API, CI) and the snapshot lane (2.0.0, CLI). When
// someone re-records with a different binary and forgets the manifest, the dashboard keeps
// claiming the old provenance -- exactly the kind of quiet drift that makes compatibility
// numbers untrustworthy.

import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";

const root = process.cwd();
const manifest = JSON.parse(readFileSync(join(root, "manifests/oracle.json"), "utf8"));
const recordedDir = join(root, "tests/differential/recorded");
const files = readdirSync(recordedDir).filter((name) => name.endsWith(".json"));

if (files.length === 0) {
  console.error("no recorded oracle files found");
  process.exit(1);
}

const expected = String(manifest.snapshotOracle.version);
let failures = 0;
for (const file of files) {
  const recording = JSON.parse(readFileSync(join(recordedDir, file), "utf8"));
  const declared = String(recording.oracle || "");
  if (!declared.includes(expected)) {
    console.error(
      `${file}: recording says "${declared}" but manifests/oracle.json snapshotOracle.version is ${expected}`,
    );
    failures += 1;
  }
  if (!file.includes(expected)) {
    console.error(`${file}: filename does not carry the recorded oracle version ${expected}`);
    failures += 1;
  }
}

if (failures > 0) {
  console.error(`${failures} oracle provenance mismatch(es); re-record or update the manifest deliberately`);
  process.exit(1);
}
console.log(`oracle pins consistent: snapshot lane ${expected}, ${files.length} recording(s)`);
