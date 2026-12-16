// Délai « événement publié -> alerte visible dans Angular ».
// Se connecte, puis recharge /alerts jusqu'à voir une alerte de seuil (Seuil) d'un patient
// E2E-<horodatage> postérieur au lancement. À lancer juste avant scripts/e2e_pipeline_check.py.
// Usage : node scripts/ui_alert_latency.mjs <navigateur> [timeout_s]
// Variables : FRONT (défaut http://localhost:4300), VS_EMAIL, VS_PASSWORD.
import { spawn, spawnSync } from 'node:child_process';
// Sous Windows, kill() ne ferme que le lanceur : les processus enfants du navigateur restent.
const killTree = p => (process.platform === 'win32'
  ? spawnSync('taskkill', ['/pid', String(p.pid), '/T', '/F'], { stdio: 'ignore' })
  : p.kill());
import { rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const [browserPath, timeoutArg] = process.argv.slice(2);
const FRONT = process.env.FRONT || 'http://localhost:4300';
const TIMEOUT = Number(timeoutArg || 180) * 1000;
const PORT = 9335;
const startTag = new Date().toISOString().replace(/[-:]/g, '').slice(0, 15); // AAAAMMJJTHHMMSS
const profile = join(tmpdir(), `vs-latency-${process.pid}`);
const browser = spawn(browserPath, ['--headless=new', `--remote-debugging-port=${PORT}`, `--user-data-dir=${profile}`, '--no-first-run', 'about:blank'], { stdio: 'ignore' });
const sleep = ms => new Promise(r => setTimeout(r, ms));
let target;
for (let i = 0; i < 50 && !target; i++) {
  try { target = (await (await fetch(`http://127.0.0.1:${PORT}/json/list`)).json()).find(t => t.type === 'page'); } catch { await sleep(200); }
}
const ws = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((res, rej) => { ws.onopen = res; ws.onerror = rej; });
let id = 0; const pending = new Map();
ws.onmessage = ev => { const m = JSON.parse(ev.data); if (m.id && pending.has(m.id)) { pending.get(m.id)(m.result); pending.delete(m.id); } };
const cdp = (method, params = {}) => new Promise(res => { const i = ++id; pending.set(i, res); ws.send(JSON.stringify({ id: i, method, params })); });
const evaluate = async expr => (await cdp('Runtime.evaluate', { expression: expr, awaitPromise: true, returnByValue: true })).result?.value;
const waitFor = async (expr, ms = 15000) => { for (let t = 0; t < ms; t += 200) { if (await evaluate(expr)) return true; await sleep(200); } return false; };

try {
  await cdp('Page.enable');
  await cdp('Page.navigate', { url: `${FRONT}/login` });
  await waitFor(`!!document.querySelector('input[name=email]')`);
  await sleep(800);
  await evaluate(`(() => { const set = (s, v) => { const e = document.querySelector(s); e.value = v; e.dispatchEvent(new Event('input', { bubbles: true })); };
    set('input[name=email]', ${JSON.stringify(process.env.VS_EMAIL)}); set('input[name=password]', ${JSON.stringify(process.env.VS_PASSWORD)});
    document.querySelector('form button').click(); })()`);
  await waitFor(`location.pathname === '/dashboard'`);
  console.log(`[sonde] connecté, attente d'un patient E2E-* >= ${startTag}`);
  const t0 = Date.now();
  let found = null;
  while (!found && Date.now() - t0 < TIMEOUT) {
    await cdp('Page.navigate', { url: `${FRONT}/alerts` });
    await waitFor(`document.querySelectorAll('tbody tr').length > 0`, 8000);
    found = await evaluate(`(() => {
      for (const tr of document.querySelectorAll('tbody tr')) {
        const m = tr.innerText.match(/E2E-(\\d{8}T\\d{6})/);
        if (m && m[1] >= ${JSON.stringify(startTag)} && /Seuil/.test(tr.innerText) && /Critique/.test(tr.innerText)) return { patient: 'E2E-' + m[1], ligne: tr.innerText.replace(/\\s+/g, ' ') };
      }
      return null; })()`);
    if (!found) await sleep(500);
  }
  console.log(JSON.stringify({ visible_dans_angular: found, horodatage_visible: found ? new Date().toISOString() : null }));
} finally {
  try { ws.send(JSON.stringify({ id: 999999, method: "Browser.close" })); } catch {} await sleep(800); ws.close(); killTree(browser); await sleep(400);
  try { rmSync(profile, { recursive: true, force: true }); } catch { /* ignoré */ }
}
