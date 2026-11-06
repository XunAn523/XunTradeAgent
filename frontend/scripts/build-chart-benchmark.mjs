import { build } from 'vite';
import react from '@vitejs/plugin-react';
import { fileURLToPath } from 'node:url';
import { resolve, sep } from 'node:path';
import { mkdirSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';

const frontend = fileURLToPath(new URL('..', import.meta.url));
const validation = resolve(frontend, '../backend/var/validation');
const outDir = resolve(validation, 's08-chart/dist');
if (!outDir.startsWith(validation + sep)) throw new Error('Benchmark output must remain in its owned validation directory');
const baseline = process.argv.includes('--baseline');
const baselineSource = resolve(frontend, 'dist/baseline-code/InteractiveCandlestickChart.tsx');
if (baseline) {
  mkdirSync(resolve(frontend, 'dist/baseline-code'), { recursive: true });
  writeFileSync(baselineSource, execFileSync('git', ['show', '8b700e4:frontend/src/components/charts/InteractiveCandlestickChart.tsx'], { cwd: frontend }));
}
await build({ configFile: false, root: resolve(frontend, 'tests/performance'), plugins: [react()],
  resolve: { alias: baseline ? [{ find: '../../src/components/charts/InteractiveCandlestickChart', replacement: baselineSource }] : [] },
  build: { outDir, emptyOutDir: true } });
