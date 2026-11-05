import { readFile, readdir, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const evidence = join(dirname(fileURLToPath(import.meta.url)), 'evidence');
const median = values => {
  const sorted = [...values].sort((a, b) => a - b);
  if (!sorted.length) return null;
  const i = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[i] : (sorted[i - 1] + sorted[i]) / 2;
};
const parse = text => text.split(/\r?\n/).filter(line => line.includes('MATRIX_JSON '))
  .map(line => JSON.parse(line.slice(line.indexOf('MATRIX_JSON ') + 12)));
const data = {};
for (const name of await readdir(evidence)) {
  if (/^(baseline|lean|reuse|current)-(matrix|confirm-\d+)\.txt$/.test(name)) {
    data[name] = parse(await readFile(join(evidence, name), 'utf8'));
  }
}
const summaries = {};
for (const [file, rows] of Object.entries(data)) {
  summaries[file] = [...new Set(rows.map(row => row.scenario))].map(scenario => {
    const selected = rows.filter(row => row.scenario === scenario);
    return {
      scenario, samples: selected.length,
      median_drained_points_s: median(selected.map(row => row.segment_drained_points_s)),
      steady_median_drained_points_s: median(selected.filter(row => row.round > 1).map(row => row.segment_drained_points_s)),
      max_sampled_heap_MiB: Math.max(...selected.map(row => row.sampled_peak_heap_bytes)) / 2 ** 20,
      final_retained_engine_MiB: selected.at(-1).retained_engine_delta_bytes / 2 ** 20,
      median_batch_p95_ms: median(selected.map(row => row.write_batch_p95_ms)),
    };
  });
}
await writeFile(join(evidence, 'summaries.json'), JSON.stringify({ data, summaries }, null, 2));
console.log(JSON.stringify(summaries, null, 2));
