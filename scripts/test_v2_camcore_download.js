// Copyright (c) 2026 NiYien. All Rights Reserved.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

class FakeElement {
  constructor() {
    this.hidden = false;
    this.listeners = new Map();
    this.style = {};
    this.textContent = '';
    this.children = [];
  }
  addEventListener(type, listener) {
    this.listeners.set(type, listener);
  }
  focus() {}
}

function loadCamCorePage(language, manifestResponse) {
  const html = fs.readFileSync(
    path.join(__dirname, '..', 'v2', language, 'camcore.html'),
    'utf8'
  );
  const ids = [...html.matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]);
  const elements = new Map(ids.map((id) => [id, new FakeElement()]));
  for (const m of html.matchAll(/<[^>]+\bid="([^"]+)"[^>]*>/g)) {
    elements.get(m[1]).hidden = /\bhidden\b/.test(m[0]);
  }
  const inlineScripts = [...html.matchAll(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/g)]
    .map((m) => m[1])
    .filter((s) => s.trim());
  assert.equal(inlineScripts.length, 1, `${language} camcore page should have one inline script`);

  const requestedUrls = [];
  const alerts = [];
  const document = {
    activeElement: null,
    body: { style: {} },
    addEventListener() {},
    getElementById(id) { return elements.get(id) || null; }
  };
  const window = { location: { href: '' } };
  const context = {
    alert(msg) { alerts.push(msg); },
    document,
    fetch(url) {
      requestedUrls.push(url);
      if (manifestResponse instanceof Error) {
        return Promise.reject(manifestResponse);
      }
      return Promise.resolve({ ok: true, json: async () => manifestResponse });
    },
    window
  };
  vm.runInNewContext(inlineScripts[0], context);
  return { elements, html, requestedUrls, alerts, window };
}

async function flushPromises() {
  for (let i = 0; i < 4; i++) {
    await new Promise((r) => setImmediate(r));
  }
}

for (const language of ['zh', 'en']) {
  test(`${language} camcore page loads Windows + macOS installers from /api/camcore-manifest`, async () => {
    const page = loadCamCorePage(language, {
      region: language === 'zh' ? 'cn' : 'global',
      installer: {
        windows: {
          version: '0.2.0',
          filename: 'CamCore_0.2.0_x64-setup.exe',
          size: 7193600,
          url: 'https://downloads.example.test/CamCore_0.2.0_x64-setup.exe'
        },
        macos: {
          version: '0.2.0',
          filename: 'CamCore_0.2.0_universal.dmg',
          size: 12247367,
          url: 'https://downloads.example.test/CamCore_0.2.0_universal.dmg'
        }
      }
    });
    await flushPromises();
    assert.deepEqual(page.requestedUrls, ['/api/camcore-manifest']);
    assert.match(page.elements.get('verWindows').textContent, /0\.2\.0/);
    assert.match(page.elements.get('verMacos').textContent, /0\.2\.0/);

    page.elements.get('btnMacos').listeners.get('click')({ preventDefault() {} });
    await flushPromises();
    assert.equal(page.elements.get('downloadModal').hidden, false);
    page.elements.get('downloadConfirmBtn').listeners.get('click')();
    assert.equal(page.window.location.href, 'https://downloads.example.test/CamCore_0.2.0_universal.dmg');
  });

  test(`${language} camcore page handles unavailable manifest gracefully`, async () => {
    const page = loadCamCorePage(language, new Error('offline'));
    await flushPromises();
    assert.ok(page.elements.get('verWindows').textContent.length > 0);
    assert.ok(page.elements.get('verMacos').textContent.length > 0);
  });
}
