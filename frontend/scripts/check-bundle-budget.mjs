import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { gzipSync } from 'node:zlib';

// Count the full cold-route JS closure, not just the small lazy entry chunk.
// Keep the frozen S08 budget; CSS and later user-triggered imports are separate.
const root = resolve(process.argv[2] ?? 'dist');
const manifest = JSON.parse(readFileSync(resolve(root, '.vite/manifest.json'), 'utf8'));
const entries = Object.keys(manifest).filter((key) => manifest[key].isEntry);
if (entries.length !== 1) throw new Error('Expected one application entry');
const routes = Object.keys(manifest).filter((key) => /^src\/pages\/.+Page\.tsx$/.test(key));
if (routes.length !== 12 || !routes.includes('src/pages/ChatPage.tsx') || !routes.includes('src/pages/WorkflowPage.tsx')) throw new Error(`Expected twelve lazy routes including ChatPage and WorkflowPage, received ${routes.length}`);
const budget = 132750;
const shell = 'src/components/layout/AppShell.tsx';
const acceptance = 'src/components/AcceptanceCenter.tsx';
if (!manifest[shell] || !manifest[acceptance]) throw new Error('Expected the workspace shell and standalone acceptance route');
const closure = (keys, found = new Set()) => {
  for (const key of keys) {
    if (found.has(key)) continue;
    if (!manifest[key]) throw new Error(`Missing manifest dependency: ${key}`);
    found.add(key);
    closure(manifest[key].imports ?? [], found);
  }
  return found;
};
let failed = false;
for (const route of [...routes, acceptance].sort()) {
  // The isolated read-only route does not load the workspace shell.
  const chunks = [...closure(route === acceptance ? [...entries, route] : [...entries, shell, route])];
  const bytes = chunks.reduce((sum, key) => sum + gzipSync(readFileSync(resolve(root, manifest[key].file))).length, 0);
  console.log(JSON.stringify({ route, js_gzip_bytes: bytes, budget_bytes: budget, chunks: chunks.map((key) => manifest[key].file) }));
  if (bytes > budget) failed = true;
}
if (failed) throw new Error('Cold-route JavaScript exceeds the frozen S08 budget');
