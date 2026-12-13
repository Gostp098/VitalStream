// Lance `ng build` et rend la main dès que la sortie est écrite.
// Contournement : avec @angular/build 21.2.x / esbuild 0.28.x, le processus de
// service esbuild reste référencé après un build réussi et `ng build` ne se
// termine jamais (Windows comme Linux). Les erreurs de build restent fatales.
import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';

const args = process.argv.slice(2);
const index = 'dist/frontend/browser/index.html';
const child = spawn('npx', ['ng', 'build', ...args], {
  stdio: ['ignore', 'pipe', 'pipe'],
  shell: process.platform === 'win32',
});

let failed = false;
let done = false;
const finish = (code) => {
  if (done) return;
  done = true;
  child.kill('SIGTERM');
  process.exit(code);
};

const watch = (stream, out) => stream.on('data', (chunk) => {
  out.write(chunk);
  const text = chunk.toString();
  if (/Application bundle generation failed|\[ERROR\]|✘/.test(text)) failed = true;
  if (text.includes('Output location:')) {
    setTimeout(() => finish(failed || !existsSync(index) ? 1 : 0), 1500);
  }
});
watch(child.stdout, process.stdout);
watch(child.stderr, process.stderr);

child.on('exit', (code) => finish(code ?? 1));
setTimeout(() => { console.error('ng build: délai dépassé'); finish(1); }, 10 * 60 * 1000).unref();
