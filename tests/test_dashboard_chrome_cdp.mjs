import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const targetUrl = process.argv[2];
const chromeBin = process.argv[3] || 'google-chrome';

if (!targetUrl) {
  console.error('Usage: node tests/test_dashboard_chrome_cdp.mjs <url> [chrome_bin]');
  process.exit(2);
}

const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-tracker-cdp-'));

function assert(cond, msg) {
  if (!cond) throw new Error(`Assertion failed: ${msg}`);
}

function launchChrome() {
  return new Promise((resolve, reject) => {
    const args = [
      '--headless=new',
      '--no-sandbox',
      '--disable-gpu',
      '--disable-dev-shm-usage',
      '--remote-debugging-port=0',
      `--user-data-dir=${userDataDir}`,
      '--window-size=1440,900',
      'about:blank',
    ];
    const proc = spawn(chromeBin, args, { stdio: ['ignore', 'ignore', 'pipe'] });
    let stderrBuf = '';
    const timer = setTimeout(() => {
      try { proc.kill('SIGKILL'); } catch {}
      reject(new Error(`Timed out waiting for Chrome DevTools WS URL. stderr=${stderrBuf}`));
    }, 10000);

    proc.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    proc.stderr.on('data', (chunk) => {
      stderrBuf += chunk.toString('utf8');
      const m = stderrBuf.match(/DevTools listening on (ws:\/\/[^\s]+)/);
      if (m) {
        clearTimeout(timer);
        resolve({ proc, wsUrl: m[1] });
      }
    });
  });
}

class CdpClient {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.exceptions = [];
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener('open', resolve, { once: true });
      this.ws.addEventListener('error', (e) => reject(new Error(`WebSocket error: ${e.message || e}`)), { once: true });
    });
    this.ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(String(ev.data));
      if (msg.id !== undefined) {
        const entry = this.pending.get(msg.id);
        if (!entry) return;
        this.pending.delete(msg.id);
        if (msg.error) {
          entry.reject(new Error(`${entry.method}: ${JSON.stringify(msg.error)}`));
        } else {
          entry.resolve(msg.result || {});
        }
      } else if (msg.method === 'Runtime.exceptionThrown') {
        this.exceptions.push(msg.params);
      }
    });
  }

  async send(method, params = {}, sessionId = undefined) {
    await this.ready;
    const id = this.nextId++;
    const payload = { id, method, params };
    if (sessionId) payload.sessionId = sessionId;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`CDP timeout on ${method}`));
      }, 10000);
      this.pending.set(id, {
        method,
        resolve: (res) => { clearTimeout(timer); resolve(res); },
        reject: (err) => { clearTimeout(timer); reject(err); },
      });
      this.ws.send(JSON.stringify(payload));
    });
  }

  async evalInSession(sessionId, expression) {
    const res = await this.send(
      'Runtime.evaluate',
      { expression, awaitPromise: true, returnByValue: true },
      sessionId,
    );
    if (res.exceptionDetails) {
      throw new Error(`Runtime exception: ${JSON.stringify(res.exceptionDetails)}`);
    }
    return res.result ? res.result.value : undefined;
  }

  close() {
    try { this.ws.close(); } catch {}
  }
}

async function waitFor(fn, timeoutMs = 8000, intervalMs = 80) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const val = await fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error('Timed out waiting for dashboard condition');
}

let chromeProc = null;
let client = null;

try {
  const launched = await launchChrome();
  chromeProc = launched.proc;
  client = new CdpClient(launched.wsUrl);

  const { targetInfos } = await client.send('Target.getTargets');
  let targetId = targetInfos.find((t) => t.type === 'page')?.targetId;
  if (!targetId) {
    const created = await client.send('Target.createTarget', { url: 'about:blank' });
    targetId = created.targetId;
  }
  const { sessionId } = await client.send('Target.attachToTarget', { targetId, flatten: true });
  await client.send('Page.enable', {}, sessionId);
  await client.send('Runtime.enable', {}, sessionId);
  await client.send('Page.navigate', { url: targetUrl }, sessionId);

  await waitFor(async () => client.evalInSession(sessionId, `
    (() => {
      const pill = document.getElementById('conn-pill');
      const cards = document.querySelectorAll('.node-card');
      const updatePill = document.getElementById('update-pill');
      return Boolean(
        pill && pill.textContent.trim() === 'Live' &&
        cards.length >= 6 &&
        updatePill && !updatePill.hidden
      );
    })()
  `)).catch(async (err) => {
    const diag = await client.evalInSession(sessionId, `
      ({
        pill: document.getElementById('conn-pill')?.textContent,
        cards: document.querySelectorAll('.node-card').length,
        updateHidden: document.getElementById('update-pill')?.hidden,
      })
    `).catch(() => ({}));
    throw new Error(`${err.message} diag=${JSON.stringify(diag)} exceptions=${JSON.stringify(client.exceptions)}`);
  });

  const domReport = await client.evalInSession(sessionId, `
    (() => {
      function parseRgb(str) {
        const m = String(str).match(/rgba?\\(([^)]+)\\)/);
        if (!m) return [255, 255, 255, 1];
        const parts = m[1].split(',').map(x => Number(x.trim()));
        return [parts[0], parts[1], parts[2], parts.length > 3 ? parts[3] : 1];
      }
      function blendOver(fg, bg) {
        const a = fg[3] ?? 1;
        return [
          fg[0] * a + bg[0] * (1 - a),
          fg[1] * a + bg[1] * (1 - a),
          fg[2] * a + bg[2] * (1 - a),
          1,
        ];
      }
      function relLum([r, g, b]) {
        const srgb = [r, g, b].map((c) => {
          const v = c / 255;
          return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4);
        });
        return 0.2126 * srgb[0] + 0.7152 * srgb[1] + 0.0722 * srgb[2];
      }
      function contrast(fgStr, bgStr) {
        const bg = parseRgb(bgStr);
        const fg = blendOver(parseRgb(fgStr), bg);
        const l1 = relLum(fg);
        const l2 = relLum(bg);
        return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05);
      }

      const nodesById = new Map((lastRenderedNodes || []).map(n => [n.id, n]));
      const heightChecks = [];
      for (const [id, sp] of nodeSprings.entries()) {
        if (sp.exiting) continue;
        const n = nodesById.get(id);
        if (!n) continue;
        const rendered = Math.ceil(sp.el.getBoundingClientRect().height / Math.max(zoom || 1, 0.01));
        const offsetH = sp.el.offsetHeight;
        const estimated = estHeight(n);
        heightChecks.push({ id, nodeType: n.nodeType, offsetH, rendered, estimated });
      }

      const pendingStep = document.querySelector('.node-step-card.status-pending');
      const pendingStepStyle = pendingStep ? getComputedStyle(pendingStep) : null;
      const pendingTitle = pendingStep ? pendingStep.querySelector('.node-name') : null;
      const pendingMeta = pendingStep ? pendingStep.querySelector('.step-meta-row') : null;
      const pendingPod = document.querySelector('.node-agent-pod.status-pending');
      const pendingPodStyle = pendingPod ? getComputedStyle(pendingPod) : null;
      const pendingPodNoBody = document.querySelector('.node-agent-pod .pod-header.no-body');

      const nestedButtons = Array.from(document.querySelectorAll('.node-step-card[role="button"] button'));
      const segPressed = Array.from(document.querySelectorAll('.seg-btn')).map(el => el.getAttribute('aria-pressed'));
      const xssScripts = document.querySelectorAll('.node-card script, .node-card img').length;
      const titleText = document.getElementById('wf-title')?.textContent || '';
      const stepHeadsValid = Array.from(document.querySelectorAll('.node-step-card .step-head[role="button"]'))
        .every(el => Boolean(el.getAttribute('aria-label')) && el.hasAttribute('aria-pressed'));

      return {
        heightChecks,
        pendingStepOpacity: pendingStepStyle ? pendingStepStyle.opacity : null,
        pendingPodOpacity: pendingPodStyle ? pendingPodStyle.opacity : null,
        pendingTitleContrast: (pendingTitle && pendingStepStyle) ? contrast(getComputedStyle(pendingTitle).color, pendingStepStyle.backgroundColor) : null,
        pendingMetaContrast: (pendingMeta && pendingStepStyle) ? contrast(getComputedStyle(pendingMeta).color, pendingStepStyle.backgroundColor) : null,
        noBodyBorderBottom: pendingPodNoBody ? getComputedStyle(pendingPodNoBody).borderBottomWidth : null,
        nestedButtonsCount: nestedButtons.length,
        segPressed,
        xssScripts,
        titleText,
        stepHeadsValid,
        hasActionMore: Boolean(document.querySelector('.node-action-more')),
      };
    })()
  `);

  assert(domReport.heightChecks.length >= 6, `expected >= 6 node height checks, got ${domReport.heightChecks.length}`);
  for (const hc of domReport.heightChecks) {
    assert(hc.estimated >= hc.offsetH, `estHeight mismatch for ${hc.id} (${hc.nodeType}): estimated=${hc.estimated} < offsetHeight=${hc.offsetH}`);
  }
  assert(domReport.pendingStepOpacity === '1', `expected pending step opacity '1', got ${domReport.pendingStepOpacity}`);
  assert(domReport.pendingPodOpacity === '1', `expected pending pod opacity '1', got ${domReport.pendingPodOpacity}`);
  assert(domReport.pendingTitleContrast >= 4.5, `pending title contrast ${domReport.pendingTitleContrast} < 4.5`);
  assert(domReport.pendingMetaContrast >= 4.5, `pending meta contrast ${domReport.pendingMetaContrast} < 4.5`);
  assert(domReport.noBodyBorderBottom === '0px', `expected no-body pod-header border-bottom 0px, got ${domReport.noBodyBorderBottom}`);
  assert(domReport.nestedButtonsCount === 0, `expected 0 nested interactive buttons, got ${domReport.nestedButtonsCount}`);
  assert(domReport.segPressed.includes('true') && domReport.segPressed.includes('false'), `expected aria-pressed on seg-btn, got ${JSON.stringify(domReport.segPressed)}`);
  assert(domReport.xssScripts === 0, `unexpected script/img nodes inside cards: ${domReport.xssScripts}`);
  assert(domReport.titleText.includes('<img'), `expected escaped XSS text in #wf-title, got ${domReport.titleText}`);
  assert(domReport.stepHeadsValid, 'expected aria-label and aria-pressed on .step-head[role="button"]');
  assert(domReport.hasActionMore, 'expected overflow .node-action-more card');

  // Test keyboard toggles + #update-popover Escape focus return
  const interactionOk = await client.evalInSession(sessionId, `
    (() => {
      const app = document.getElementById('app');
      const leftBefore = app.classList.contains('sidebar-closed');
      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'b', ctrlKey: true, bubbles: true }));
      const leftAfter = app.classList.contains('sidebar-closed');
      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'b', ctrlKey: true, bubbles: true }));

      const rightBefore = app.classList.contains('insp-closed');
      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'b', ctrlKey: true, altKey: true, bubbles: true }));
      const rightAfter = app.classList.contains('insp-closed');
      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'b', ctrlKey: true, altKey: true, bubbles: true }));

      const pill = document.getElementById('update-pill');
      const popover = document.getElementById('update-popover');
      const copyBtn = document.getElementById('update-copy-btn');
      pill.click();
      const openedFocusOnCopy = document.activeElement === copyBtn && !popover.hidden && pill.getAttribute('aria-expanded') === 'true';
      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
      const closedFocusOnPill = document.activeElement === pill && popover.hidden && pill.getAttribute('aria-expanded') === 'false';

      return { leftBefore, leftAfter, rightBefore, rightAfter, openedFocusOnCopy, closedFocusOnPill };
    })()
  `);
  assert(interactionOk.leftBefore !== interactionOk.leftAfter, 'Ctrl+B did not toggle left panel');
  assert(interactionOk.rightBefore !== interactionOk.rightAfter, 'Ctrl+Alt+B did not toggle right panel');
  assert(interactionOk.openedFocusOnCopy, 'Opening update popover did not focus copy button');
  assert(interactionOk.closedFocusOnPill, 'Escape on update popover did not restore focus to pill');

  // Test narrow viewport drawer (<900px)
  await client.send('Emulation.setDeviceMetricsOverride', {
    width: 800,
    height: 820,
    deviceScaleFactor: 1,
    mobile: false,
  }, sessionId);
  const narrowOk = await client.evalInSession(sessionId, `
    (() => {
      const app = document.getElementById('app');
      const backdrop = document.getElementById('panel-backdrop');
      document.getElementById('sidebar-toggle-btn').click();
      const opened = !app.classList.contains('sidebar-closed') && backdrop.classList.contains('visible');
      document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
      const closed = app.classList.contains('sidebar-closed') && !backdrop.classList.contains('visible');
      return { opened, closed };
    })()
  `);
  assert(narrowOk.opened && narrowOk.closed, `narrow drawer toggle/Escape failed: ${JSON.stringify(narrowOk)}`);

  assert(client.exceptions.length === 0, `Unhandled browser JS exceptions: ${JSON.stringify(client.exceptions)}`);
  console.log('CHROME_CDP_DOM_TESTS_OK', JSON.stringify({ checkedNodes: domReport.heightChecks.length }));
} finally {
  if (client) client.close();
  if (chromeProc) {
    try { chromeProc.kill('SIGKILL'); } catch {}
  }
  fs.rmSync(userDataDir, { recursive: true, force: true });
}
