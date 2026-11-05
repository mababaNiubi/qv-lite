import { readdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const evidence = join(dirname(fileURLToPath(import.meta.url)), 'evidence');
const mean = xs => xs.reduce((a, b) => a + b, 0) / xs.length;
const median = xs => {
  const a = [...xs].sort((x, y) => x - y);
  return (a[Math.floor((a.length - 1) / 2)] + a[Math.floor(a.length / 2)]) / 2;
};
const groups = new Map();
for (const dir of await readdir(evidence, { withFileTypes: true })) {
  if (!dir.isDirectory()) continue;
  const files = await readdir(join(evidence, dir.name));
  const records = files.includes('measurements.jsonl')
    ? (await readFile(join(evidence, dir.name, 'measurements.jsonl'), 'utf8')).trim().split(/\r?\n/).map(line => JSON.parse(line))
    : await Promise.all(files.filter(file => /-p\d+-(baseline|shared)\.json$/.test(file)).map(async file => JSON.parse(await readFile(join(evidence, dir.name, file), 'utf8'))));
  for (const run of records) {
    const rows = run.rounds;
    const key = [run.tags, run.kind, run.cadence, run.layout, run.memory_limit, rows[0].points, rows.length,run.gogc??'100'].join('/');
    const groupsByPair = groups.get(key) ?? new Map();
    groups.set(key, groupsByPair);
    const pairId = `${dir.name}/${run.pair}`;
    const pair = groupsByPair.get(pairId) ?? {};
    if (pair[run.variant]) throw Error(`duplicate ${key} ${pairId} ${run.variant}`);
    pair[run.variant] = {
      pps: 1000 * mean(rows.map(r => r.points)) / mean(rows.map(r => r.segment_drained_ms)),
      steadyPps: rows.at(-1).segment_drained_points_s,
      heapMiB: rows.at(-1).retained_engine_delta_bytes / 2 ** 20,
      peakWorkingSetMiB: run.peak_working_set_bytes / 2 ** 20,
      p95Ms: median(rows.map(r => r.write_batch_p95_ms)),
      gcCPU: mean(rows.map(r => r.gc_cpu_s)),
      blocks: mean(rows.map(r => r.segment_blocks_added)),
      sample: rows.at(-1).timestamp_wire_sample,
    };
    groupsByPair.set(pairId, pair);
  }
}
const results = [];
for (const [key, byPair] of groups) {
  const pairs = [...byPair.values()].filter(p => p.baseline && p.shared);
  if (!pairs.length) continue;
  const ratios = pairs.map(p => p.shared.pps / p.baseline.pps);
  const average = (v, k) => mean(pairs.map(p => p[v][k]));
  const pct = ratio => +(100 * (ratio - 1)).toFixed(1);
  const round = n => +n.toFixed(2);
  const row = { key, pairs: pairs.length,
    base_kpps: round(average('baseline', 'pps') / 1000), shared_kpps: round(average('shared', 'pps') / 1000),
    speed_pct: pct(Math.exp(mean(ratios.map(Math.log)))), paired_speed_pct: ratios.map(pct),
    steady_speed_pct: pct(Math.exp(mean(pairs.map(p => Math.log(p.shared.steadyPps / p.baseline.steadyPps))))),
  };
  for (const k of ['heapMiB','peakWorkingSetMiB','p95Ms','gcCPU','blocks']) {
    row[k] = [round(average('baseline', k)), round(average('shared', k))];
  }
  row.maxPeakWorkingSetMiB = ['baseline','shared'].map(v=>round(Math.max(...pairs.map(p=>p[v].peakWorkingSetMiB))));
  row.packed_pct = ['baseline','shared'].map(v => round(mean(pairs.map(p => 100 * p[v].sample.packed / Object.values(p[v].sample).reduce((a,b)=>a+b,0)))));
  results.push(row);
}
results.sort((a,b)=>a.key.localeCompare(b.key, undefined, {numeric:true}));
await writeFile(join(evidence, 'summary.json'), JSON.stringify(results,null,2));
console.table(results.map(r=>({case:r.key.split('/').slice(0,4).join('/'),gogc:r.key.split('/').at(-1),n:r.pairs,delta:r.speed_pct,pairs:r.paired_speed_pct.join(' '),heap:r.heapMiB.join(' / '),RSS:r.peakWorkingSetMiB.join(' / '),p95:r.p95Ms.join(' / '),packed:r.packed_pct.join(' / ')})));
