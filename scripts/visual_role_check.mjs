import { mkdirSync, writeFileSync } from 'node:fs';

const port = process.env.VITALSTREAM_CDP_PORT ?? '9225';
const frontend = process.env.VITALSTREAM_FRONTEND_URL ?? 'http://127.0.0.1:4200';
const api = process.env.VITALSTREAM_API_URL ?? 'http://localhost:8000';
const users = JSON.parse(process.env.VITALSTREAM_QA_USERS_JSON ?? '[]');
if (!users.length) throw new Error('VITALSTREAM_QA_USERS_JSON must contain demo accounts.');

const targets = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json();
const target = targets.find(x => x.type === 'page' && x.url.startsWith(frontend));
if (!target) throw new Error(`No browser tab is open at ${frontend}`);
const ws = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((resolve, reject) => {
  ws.addEventListener('open', resolve, { once: true });
  ws.addEventListener('error', reject, { once: true });
});

let nextId = 0;
const pending = new Map();
ws.addEventListener('message', event => {
  const msg = JSON.parse(event.data);
  if (!msg.id || !pending.has(msg.id)) return;
  const { resolve, reject } = pending.get(msg.id);
  pending.delete(msg.id);
  msg.error ? reject(new Error(msg.error.message)) : resolve(msg.result);
});
function cdp(method, params = {}) {
  const id = ++nextId;
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject });
    ws.send(JSON.stringify({ id, method, params }));
  });
}
async function evaluate(expression) {
  const result = await cdp('Runtime.evaluate', { expression, awaitPromise: true, returnByValue: true });
  if (result.exceptionDetails) throw new Error(result.exceptionDetails.text);
  return result.result.value;
}
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
await cdp('Page.enable');
await cdp('Runtime.enable');
await cdp('Emulation.setDeviceMetricsOverride', { width: 1440, height: 1000, deviceScaleFactor: 1, mobile: false });
mkdirSync('docs/evidence/role-screenshots', { recursive: true });

const results = [];
for (const user of users) {
  const login = await evaluate(`(async()=>{
    const r=await fetch(${JSON.stringify(api + '/auth/login')},{method:'POST',credentials:'include',headers:{'Content-Type':'application/json'},body:JSON.stringify({email:${JSON.stringify(user.email)},password:${JSON.stringify(user.password)}})});
    let body={}; try{body=await r.json()}catch{}
    if(!r.ok)return {login:r.status,detail:body.detail};
    const m=await fetch(${JSON.stringify(api + '/auth/me')},{credentials:'include'});
    let me={}; try{me=await m.json()}catch{}
    return {login:r.status,me:m.status,role:me.role,email:me.email};
  })()`);
  const row = { requestedRole: user.role, login: login.login, session: login.me ?? null, actualRole: login.role ?? null };
  if (login.login === 200 && login.me === 200) {
    await cdp('Page.navigate', { url: `${frontend}/dashboard` });
    let page;
    for (let i = 0; i < 40; i++) {
      await delay(500);
      page = await evaluate(`(()=>({url:location.href,text:document.body.innerText}))()`);
      if (page.text.includes('Vue d’ensemble') && !page.text.includes('Chargement des données…')) break;
    }
    await delay(2000);
    row.dashboardTitle = page?.text.includes('Vue d’ensemble') ?? false;
    row.dashboardLoaded = !page?.text.includes('Chargement des données…');
    row.apiOverview = await evaluate(`(async()=>{try{const r=await fetch(${JSON.stringify(api + '/dashboard/overview')},{credentials:'include',signal:AbortSignal.timeout(15000)});const body=await r.json();return {status:r.status,role:body.role,patients:body.patients}}catch(e){return {error:String(e)}}})()`);
    row.apiRequests = await evaluate(`performance.getEntriesByType('resource').map(x=>x.name).filter(x=>x.includes(':8000')).slice(-8)`);
    row.angularState = await evaluate(`(()=>{try{const c=ng.getComponent(document.querySelector('app-dashboard'));return {loading:c.loading,error:c.error,hasOverview:!!c.overview,patients:c.overview?.patients}}catch(e){return {error:String(e)}}})()`);
    await delay(1000);
    page = await evaluate(`(()=>({url:location.href,text:document.body.innerText}))()`);
    row.dashboardLoaded = !page.text.includes('Chargement des données…');
    row.visibleMenu = await evaluate(`Array.from(document.querySelectorAll('aside a, nav a')).map(a=>a.innerText.trim()).filter(Boolean)`);
    row.styles = await evaluate(`(()=>({layout:getComputedStyle(document.querySelector('.app-layout')).display,sidebar:getComputedStyle(document.querySelector('.sidebar')).position,sidebarWidth:getComputedStyle(document.querySelector('.sidebar')).width,stylesheets:document.styleSheets.length}))()`);
    const shot = await cdp('Page.captureScreenshot', { format: 'png', captureBeyondViewport: true });
    writeFileSync(`docs/evidence/role-screenshots/${user.role}.png`, Buffer.from(shot.data, 'base64'));
    if (user.role === 'admin') {
      await cdp('Page.navigate', { url: `${frontend}/admin/users` });
      for (let i = 0; i < 40; i++) {
        await delay(500);
        const text = await evaluate('document.body.innerText');
        if (text.includes('Gestion des utilisateurs')) break;
      }
      await delay(2000);
      const adminShot = await cdp('Page.captureScreenshot', { format: 'png', captureBeyondViewport: true });
      writeFileSync('docs/evidence/role-screenshots/admin-users.png', Buffer.from(adminShot.data, 'base64'));
    }
  } else {
    row.detail = login.detail ?? null;
  }
  results.push(row);
}
console.log(JSON.stringify(results, null, 2));
ws.close();
