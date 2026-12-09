// Groups the compiler errors of the generated clients by description and flavor, and prints a table.
// Usage: node check-summary.mjs <compiler output> <generation.txt> <summary.json>
import fs from 'node:fs';

const [logFile, generationFile, summaryFile] = process.argv.slice(2);
const log = fs.readFileSync(logFile, 'utf8').replace(/\x1b\[[0-9;]*m/g, '');
const rows = new Map();
for (const line of fs.readFileSync(generationFile, 'utf8').trim().split('\n')) {
  const [name, flavor, version, status] = line.split(' ');
  if (!rows.has(name)) {
    rows.set(name, { name, version, promises: 'not generated', observables: 'not generated', errors: [] });
  }
  rows.get(name)[flavor] = status === 'generated' ? 'ok' : 'generation failed';
}
let other = 0;
for (const line of log.split('\n')) {
  if (!/error (TS|NG)\d+/.test(line)) {
    continue;
  }
  const match = /src\/api\/([^/]+)\/(promises|observables)\//.exec(line);
  const row = match && rows.get(match[1]);
  if (row) {
    row[match[2]] = row[match[2]] === 'ok' ? 1 : row[match[2]] + 1;
    row.errors.push(line.trim());
  } else {
    other++;
    console.log(`Not in a generated client: ${line.trim()}`);
  }
}
const cell = value => typeof value === 'number' ? `${value} error(s)` : value;
console.log('| Description | OpenAPI | promises | observables |');
console.log('| --- | --- | --- | --- |');
for (const row of rows.values()) {
  console.log(`| ${row.name} | ${row.version} | ${cell(row.promises)} | ${cell(row.observables)} |`);
}
for (const row of rows.values()) {
  for (const error of row.errors.slice(0, 20)) {
    console.log(error);
  }
}
const summary = [...rows.values()].map(({ errors, ...row }) => ({ ...row, errorCount: errors.length }));
fs.writeFileSync(summaryFile, JSON.stringify({ rows: summary, other }, null, 2));
// The 3.0 / 3.1 output is identical with and without the 3.2 change (see verify-3.2.yml), so their errors are older
const older = summary.filter(row => row.errorCount > 0 && !row.name.startsWith('openapi32-'));
if (older.length > 0) {
  console.log(`Errors in older descriptions, not caused by the 3.2 change: ${older.map(row => row.name).join(', ')}`);
}
const failed = summary.some(row => row.errorCount > 0 && row.name.startsWith('openapi32-')) || other > 0;
process.exit(failed ? 1 : 0);
