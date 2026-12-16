// Captures d'écran du frontend (desktop 1440 px et mobile 390 px) via un navigateur
// Chromium headless isolé piloté par CDP. Connexion par le formulaire de l'interface.
// Usage :
//   node scripts/ui_screenshots.mjs <chrome|msedge.exe> <dossier_sortie>
// Variables : FRONT (défaut http://localhost:4300), VS_EMAIL, VS_PASSWORD,
//             PAGES (défaut "dashboard,patients,alerts,monitoring,admin/users").
import { spawn, spawnSync } from 'node:child_process';
// Sous Windows, kill() ne ferme que le lanceur : les processus enfants du navigateur restent.
const killTree = p => (process.platform === 'win32'
  ? spawnSync('taskkill', ['/pid', String(p.pid), '/T', '/F'], { stdio: 'ignore' })
  : p.kill());
import { mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const [browserPath, outDir] = process.argv.slice(2);
if (!browserPath || !outDir) throw new Error('Usage : node ui_screenshots.mjs <navigateur> <dossier>');
const FRONT = process.env.FRONT || 'http://localhost:4300';
const PAGES = (process.env.PAGES || 'dashboard,patients,alerts,monitoring,admin/users').split(',');
const PORT = 9334;
mkdirSync(outDir, { recursive: true });
const profile = join(tmpdir(), `vs-shots-${process.pid}`);

const browser = spawn(browserPath, [
  '--headless=new', `--remote-debugging-port=${PORT}`, `--user-data-dir=${profile}`,
  '--no-first-run', '--no-default-browser-check', '--hide-scrollbars', 'about:blank',
], { stdio: 'ignore' });

const sleep = ms => new Promise(r => setTimeout(r, ms));
let target;
for (let i = 0; i < 50 && !target; i++) {
  try { target = (await (await fetch(`http://127.0.0.1:${PORT}/json/list`)).json()).find(t => t.type === 'page'); }
  catch { await sleep(200); }
}
if (!target) { killTree(browser); throw new Error('Navigateur headless injoignable'); }

const ws = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((res, rej) => { ws.onopen = res; ws.onerror = rej; });
let id = 0; const pending = new Map(); const errors = [];
ws.onmessage = ev => {
  const m = JSON.parse(ev.data);
  if (m.id && pending.has(m.id)) { const p = pending.get(m.id); pending.delete(m.id); m.error ? p.rej(new Error(m.error.message)) : p.res(m.result); }
  if (m.method === 'Runtime.exceptionThrown') errors.push(m.params.exceptionDetails.text);
};
const cdp = (method, params = {}) => new Promise((res, rej) => { const i = ++id; pending.set(i, { res, rej }); ws.send(JSON.stringify({ id: i, method, params })); });
const evaluate = async expr => (await cdp('Runtime.evaluate', { expression: expr, awaitPromise: true, returnByValue: true })).result.value;
const waitFor = async (expr, ms = 15000) => { for (let t = 0; t < ms; t += 250) { if (await evaluate(expr)) return true; await sleep(250); } return false; };

async function viewport(width, height, mobile) {
  await cdp('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile });
}
async function shot(name, fullPage = true) {
  await sleep(600);
  const { contentSize } = await cdp('Page.getLayoutMetrics');
  const clip = fullPage ? { x: 0, y: 0, width: contentSize.width, height: Math.min(contentSize.height, 2400), scale: 1 } : undefined;
  const { data } = await cdp('Page.captureScreenshot', { format: 'png', captureBeyondViewport: fullPage, ...(clip ? { clip } : {}) });
  writeFileSync(join(outDir, `${name}.png`), Buffer.from(data, 'base64'));
}
async function go(path) {
  await cdp('Page.navigate', { url: `${FRONT}/${path}` });
  await waitFor(`document.readyState === 'complete'`);
}

const result = { front: FRONT, pages: {} };
try {
  await cdp('Page.enable'); await cdp('Runtime.enable');
  for (const [label, w, h, mobile] of [['desktop', 1440, 900, false], ['mobile', 390, 844, true]]) {
    await viewport(w, h, mobile);
    await go('login');
    await waitFor(`!!document.querySelector('input[name=email]')`);
    await sleep(1200); // hydratation SSR en mode dev
    await shot(`${label}-login`, false);
    await evaluate(`(() => {
      const set = (sel, v) => { const el = document.querySelector(sel); el.value = v; el.dispatchEvent(new Event('input', { bubbles: true })); };
      set('input[name=email]', ${JSON.stringify(process.env.VS_EMAIL)});
      set('input[name=password]', ${JSON.stringify(process.env.VS_PASSWORD)});
      document.querySelector('form button[type=submit], form button:not([type])').click();
    })()`);
    result[`${label}_login`] = await waitFor(`location.pathname === '/dashboard'`);
    for (const page of PAGES) {
      await go(page);
      await waitFor(`document.querySelectorAll('tbody tr').length > 0`, 12000);
      await sleep(1500);
      const name = `${label}-${page.replace('/', '-')}`;
      result.pages[name] = await evaluate(`({ rows: document.querySelectorAll('tbody tr').length,
        overflowX: document.documentElement.scrollWidth > window.innerWidth })`);
      await shot(name);
    }
    // Déconnexion pour repartir de la page de connexion au format suivant.
    await evaluate(`[...document.querySelectorAll('button')].find(b => /déconnexion/i.test(b.textContent))?.click()`);
    await waitFor(`location.pathname === '/login'`, 5000);
  }
} finally {
  result.errors = errors.slice(0, 10);
  writeFileSync(join(outDir, 'result.json'), JSON.stringify(result, null, 2));
  console.log(JSON.stringify(result, null, 2));
  try { ws.send(JSON.stringify({ id: 999999, method: "Browser.close" })); } catch {} await sleep(800); ws.close(); killTree(browser);
  await sleep(500);
  try { rmSync(profile, { recursive: true, force: true }); } catch { /* profil verrouillé : ignoré */ }
}
