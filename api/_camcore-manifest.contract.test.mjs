// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 CamCore Project. Clean-Room Implementation.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const VALID_SIG_B64 =
  "91djRhoFLeaQGt3FEjNb4dHD9YAjG+Y8pEjioQwu+GC0GFPi9K0J4TUJULEcsxF1VfmP9uNNF5+7IqeT0zrcCQ==";
const VALID_PUB_HEX =
  "03a107bff3ce10be1d70dd18e74bc09967e4d6309ba50d5f1ddc8664125531b8";
const VALID_KEY_ID = "ed25519:56475aa75463474c";

async function importCamCoreManifest() {
  const source = readFileSync(join(here, "_camcore-manifest.js"), "utf8")
    .replace(
      'import { getGeo } from "./_geo";',
      `async function getGeo(req, options = {}) {
        const headerCountry = req?.headers?.["x-vercel-ip-country"] || "";
        return {
          country: String(req?.query?.country || headerCountry || options.fallbackCountry || "US").toUpperCase(),
          source: req?.query?.country ? "query" : (headerCountry ? "vercel" : "fallback"),
          city: "Test City",
        };
      }`
    )
    .replace(
      'from "./_direct-link";',
      `from ${JSON.stringify(pathToFileURL(join(here, "_direct-link.js")).href)};`
    )
    .replace(
      'import { resolvePan123ReleaseDownloadUrl } from "./_pan123";',
      `async function resolvePan123ReleaseDownloadUrl(tag, relativePath) {
        return "https://pan123-api.example.test/" + tag + "/" + relativePath;
      }`
    );

  return import(`data:text/javascript;base64,${Buffer.from(source).toString("base64")}`);
}

async function withEnv(values, fn) {
  const original = { ...process.env };
  for (const key of Object.keys(process.env)) {
    if (key.startsWith("CAMCORE_") || key.startsWith("NIYIEN_") || key.startsWith("PAN123_")) {
      delete process.env[key];
    }
  }
  Object.assign(process.env, values);
  try {
    return await fn();
  } finally {
    process.env = original;
  }
}

function makeReq(query = {}, headers = {}, method = "GET") {
  return {
    method,
    query,
    headers: {
      host: "www.niyien.test",
      "x-forwarded-proto": "https",
      ...headers,
    },
  };
}

function makeRes() {
  const headers = new Map();
  return {
    headers,
    statusCode: 200,
    body: null,
    setHeader(name, value) {
      headers.set(name.toLowerCase(), value);
    },
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(payload) {
      this.body = payload;
      return this;
    },
  };
}

function makeSamplePolicy({ sdSigningChannel = "release", baseSigningChannel = "release" } = {}) {
  const signedFields = (channel) =>
    channel === "release"
      ? {
          signing_channel: "release",
          key_id: VALID_KEY_ID,
          signing_pubkey_ed25519_hex: VALID_PUB_HEX,
          signature: VALID_SIG_B64,
        }
      : { signing_channel: channel };

  return {
    schema_version: "camcore.release_policy.v1",
    targets: {
      panasonic_dc_s5_v290: {
        brand: "panasonic",
        model_code: "MC801",
        display_name: "Panasonic LUMIX DC-S5",
        fw_version: "2.90",
        fw_version_word: "0x02900290",
        release_tag: "camcore-s5-v290-v2.0.0",
        sd_bundle: {
          schema_version: "camcore.sd_bundle.v2",
          version: "2.0.0",
          ...signedFields(sdSigningChannel),
          manifest: {
            filename: "manifest.ccpkg.json",
            cn_path: "sd_bundle/manifest.ccpkg.json",
            github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-manifest.ccpkg.json",
            size: 1280,
            sha256: "1".repeat(64),
          },
          files: [
            {
              role: "core",
              filename: "CORE.BIN",
              sd_path: "CAMCORE/S5_V290/CORE.BIN",
              cn_path: "sd_bundle/CAMCORE/S5_V290/CORE.BIN",
              github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-CORE.BIN",
              size: 34604,
              sha256: "2".repeat(64),
            },
            {
              role: "module",
              name: "gyrf_rec",
              mod_id: "0x47595246",
              version: "2.0.0",
              filename: "GYRF.CCM",
              sd_path: "CAMCORE/S5_V290/GYRF.CCM",
              cn_path: "sd_bundle/CAMCORE/S5_V290/GYRF.CCM",
              github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-GYRF.CCM",
              size: 34396,
              sha256: "3".repeat(64),
            },
          ],
          changelog: "Initial DC-S5 V2.90 hot-update bundle",
          changelogs: {
            en: "Initial DC-S5 V2.90 hot-update bundle",
            zh: "DC-S5 V2.90 初始热更新包",
          },
        },
        base_patch: {
          schema_version: "camcore.base_patch.v2",
          version: "2.0.0",
          patch_id: "panasonic-mc801-v290-stage1-v2.0.0",
          ...signedFields(baseSigningChannel),
          manifest: {
            filename: "panasonic_mc801_v290.ccbp.json",
            cn_path: "base_patch/panasonic_mc801_v290.ccbp.json",
            github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-panasonic_mc801_v290.ccbp.json",
            size: 5900,
            sha256: "4".repeat(64),
          },
          files: [
            {
              role: "safe_gate",
              filename: "s5_v29_safe_gate.bin",
              cn_path: "base_patch/s5_v29_safe_gate.bin",
              github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-s5_v29_safe_gate.bin",
              size: 6836,
              sha256: "5".repeat(64),
            },
            {
              role: "stage1",
              filename: "s5_v29_stage1.bin",
              cn_path: "base_patch/s5_v29_stage1.bin",
              github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-s5_v29_stage1.bin",
              size: 2009,
              sha256: "6".repeat(64),
            },
          ],
        },
        ram_live: {
          schema_version: "camcore.ram_live.v2",
          version: "2.0.0",
          ...signedFields("release"),
          manifest: {
            filename: "panasonic_mc801_v290.ccram.json",
            cn_path: "ram_live/panasonic_mc801_v290.ccram.json",
            github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-panasonic_mc801_v290.ccram.json",
            size: 1700,
            sha256: "7".repeat(64),
          },
          files: [
            {
              role: "ram_core",
              filename: "RAM_CORE.BIN",
              cn_path: "ram_live/RAM_CORE.BIN",
              github_asset: "camcore-panasonic_dc_s5_v290-2.0.0-RAM_CORE.BIN",
              size: 34540,
              sha256: "8".repeat(64),
            },
          ],
        },
      },
    },
  };
}

describe("CamCore independent cloud manifest endpoint", () => {
  it("routes CN clients to 123 proxy/direct/api URLs and Global clients to GitHub Releases", async () => {
    const mod = await importCamCoreManifest();
    const policyJson = JSON.stringify(makeSamplePolicy());

    // CN default proxy mode -> /api/download/content/<tag>/<cn_path>
    const cnProxy = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: policyJson }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "CN" }))
    );
    assert.equal(cnProxy.schema_version, "camcore.cloud_manifest.v1");
    assert.equal(cnProxy.region, "cn");
    assert.equal(cnProxy.download_provider, "pan123");
    const cnTarget = cnProxy.targets.panasonic_dc_s5_v290;
    assert.ok(cnTarget, "panasonic_dc_s5_v290 target must be present");
    assert.equal(
      cnTarget.sd_bundle.manifest.url,
      "https://www.niyien.test/api/download/content/camcore-s5-v290-v2.0.0/sd_bundle/manifest.ccpkg.json"
    );
    assert.equal(
      cnTarget.sd_bundle.files[0].url,
      "https://www.niyien.test/api/download/content/camcore-s5-v290-v2.0.0/sd_bundle/CAMCORE/S5_V290/CORE.BIN"
    );
    assert.equal(
      cnTarget.base_patch.files[0].url,
      "https://www.niyien.test/api/download/content/camcore-s5-v290-v2.0.0/base_patch/s5_v29_safe_gate.bin"
    );
    assert.equal(
      cnTarget.ram_live.files[0].url,
      "https://www.niyien.test/api/download/content/camcore-s5-v290-v2.0.0/ram_live/RAM_CORE.BIN"
    );

    // CN direct mode -> real _direct-link.js CDN URL
    const cnDirect = await withEnv(
      { CAMCORE_RELEASE_POLICY_JSON: policyJson, CAMCORE_CN_DOWNLOAD_MODE: "direct" },
      () => mod.buildCamCoreManifestPayload(makeReq({ country: "CN" }))
    );
    assert.equal(
      cnDirect.targets.panasonic_dc_s5_v290.sd_bundle.files[0].url,
      "https://1846941948.cdn.123clouddisk.com/1846941948/releases/camcore-s5-v290-v2.0.0/sd_bundle/CAMCORE/S5_V290/CORE.BIN"
    );

    // CN api mode -> _pan123.js resolver
    const cnApi = await withEnv(
      { CAMCORE_RELEASE_POLICY_JSON: policyJson, CAMCORE_CN_DOWNLOAD_MODE: "api" },
      () => mod.buildCamCoreManifestPayload(makeReq({ country: "CN" }))
    );
    assert.equal(
      cnApi.targets.panasonic_dc_s5_v290.ram_live.files[0].url,
      "https://pan123-api.example.test/camcore-s5-v290-v2.0.0/ram_live/RAM_CORE.BIN"
    );

    // Global -> GitHub Releases flat asset URL
    const globalPayload = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: policyJson }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.equal(globalPayload.region, "global");
    assert.equal(globalPayload.download_provider, "github");
    const ghTarget = globalPayload.targets.panasonic_dc_s5_v290;
    assert.equal(
      ghTarget.sd_bundle.files[0].url,
      "https://github.com/NiYien/gyroflow/releases/download/camcore-s5-v290-v2.0.0/camcore-panasonic_dc_s5_v290-2.0.0-CORE.BIN"
    );
    assert.equal(
      ghTarget.base_patch.manifest.url,
      "https://github.com/NiYien/gyroflow/releases/download/camcore-s5-v290-v2.0.0/camcore-panasonic_dc_s5_v290-2.0.0-panasonic_mc801_v290.ccbp.json"
    );
  });

  it("rejects unsigned_dev packages in default release channel and exposes them only in dev channel", async () => {
    const mod = await importCamCoreManifest();
    const mixedPolicy = JSON.stringify(
      makeSamplePolicy({ sdSigningChannel: "unsigned_dev", baseSigningChannel: "release" })
    );

    const relPayload = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: mixedPolicy }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.equal(relPayload.channel, "release");
    assert.equal(relPayload.targets.panasonic_dc_s5_v290.sd_bundle, undefined);
    assert.ok(relPayload.targets.panasonic_dc_s5_v290.base_patch);
    assert.ok(relPayload.targets.panasonic_dc_s5_v290.ram_live);

    const devPayload = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: mixedPolicy }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "US", channel: "dev" }))
    );
    assert.equal(devPayload.channel, "dev");
    assert.equal(devPayload.targets.panasonic_dc_s5_v290.sd_bundle.signing_channel, "unsigned_dev");
  });

  it("rejects release packages with missing or malformed Ed25519 signature metadata", async () => {
    const mod = await importCamCoreManifest();
    const policy = makeSamplePolicy();
    policy.targets.panasonic_dc_s5_v290.sd_bundle.signature = "not-valid-64-byte-sig";
    policy.targets.panasonic_dc_s5_v290.base_patch.key_id = "";

    const payload = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: JSON.stringify(policy) }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.equal(payload.targets.panasonic_dc_s5_v290.sd_bundle, undefined);
    assert.equal(payload.targets.panasonic_dc_s5_v290.base_patch, undefined);
    assert.ok(payload.targets.panasonic_dc_s5_v290.ram_live);
  });

  it("strictly strips any stock firmware filename or oversized (>5 MB) blob", async () => {
    const mod = await importCamCoreManifest();
    const policy = makeSamplePolicy();
    // Inject forbidden stock firmware name in base_patch
    policy.targets.panasonic_dc_s5_v290.base_patch.files.push({
      role: "forbidden",
      filename: "S5___V29.bin",
      size: 1024,
      sha256: "f".repeat(64),
    });
    // Inject forbidden .upd in sd_bundle
    policy.targets.panasonic_dc_s5_v290.sd_bundle.files.push({
      role: "forbidden",
      filename: "MC801.upd",
      size: 1024,
      sha256: "e".repeat(64),
    });
    // Inject >5 MB blob in ram_live
    policy.targets.panasonic_dc_s5_v290.ram_live.files[0].size = 6 * 1024 * 1024;

    const payload = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: JSON.stringify(policy) }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.deepEqual(payload.targets, {});

    // Explicit cn_url / global_url pointing to stock firmware must also be rejected
    const urlPolicy = makeSamplePolicy();
    urlPolicy.targets.panasonic_dc_s5_v290.sd_bundle.files[0].cn_url =
      "https://cdn.example.test/files/S5___V29.bin";
    urlPolicy.targets.panasonic_dc_s5_v290.sd_bundle.files[0].global_url =
      "https://github.com/NiYien/gyroflow/releases/download/v2.0.0/MC801.upd";
    for (const country of ["CN", "US"]) {
      const res = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: JSON.stringify(urlPolicy) }, () =>
        mod.buildCamCoreManifestPayload(makeReq({ country }))
      );
      assert.equal(res.targets.panasonic_dc_s5_v290.sd_bundle, undefined);
    }
  });

  it("reads only CAMCORE_RELEASE_POLICY_JSON and never reads NIYIEN_RELEASE_POLICY_JSON", async () => {
    const mod = await importCamCoreManifest();
    const payload = await withEnv(
      {
        NIYIEN_RELEASE_POLICY_JSON: JSON.stringify(makeSamplePolicy()),
      },
      () => mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.deepEqual(payload.targets, {});
  });

  it("filters by target query param and enforces HTTP GET + no-CDN-store headers", async () => {
    const mod = await importCamCoreManifest();
    const policy = makeSamplePolicy();
    policy.targets.panasonic_dc_s5ii_v300 = {
      ...policy.targets.panasonic_dc_s5_v290,
      model_code: "MC901",
      display_name: "Panasonic LUMIX DC-S5II",
    };

    const resGet = makeRes();
    await withEnv({ CAMCORE_RELEASE_POLICY_JSON: JSON.stringify(policy) }, () =>
      mod.default(makeReq({ country: "CN", target: "panasonic_dc_s5_v290" }), resGet)
    );
    assert.equal(resGet.statusCode, 200);
    assert.equal(resGet.headers.get("cache-control"), "private, max-age=300");
    assert.equal(resGet.headers.get("vercel-cdn-cache-control"), "no-store");
    assert.equal(resGet.headers.get("cdn-cache-control"), "no-store");
    assert.deepEqual(Object.keys(resGet.body.targets), ["panasonic_dc_s5_v290"]);

    const resPost = makeRes();
    await mod.default(makeReq({}, {}, "POST"), resPost);
    assert.equal(resPost.statusCode, 405);
    assert.equal(resPost.headers.get("allow"), "GET");
  });

  it("is protected against CDN geo-leak caching in vercel.json", () => {
    const vercel = JSON.parse(readFileSync(join(here, "..", "vercel.json"), "utf8"));
    assert.ok(vercel.functions["api/manifest.js"], "vercel.json must configure api/manifest.js");
    const rw = (vercel.rewrites || []).find((item) => item.source === "/api/camcore-manifest");
    assert.equal(rw?.destination, "/api/manifest?component=camcore", "vercel.json must route /api/camcore-manifest via /api/manifest");
    const hdr = vercel.headers.find((item) => item.source === "/api/camcore-manifest");
    assert.ok(hdr, "vercel.json must define no-store CDN headers for /api/camcore-manifest");
    const map = Object.fromEntries(hdr.headers.map((h) => [h.key, h.value]));
    assert.equal(map["Vercel-CDN-Cache-Control"], "no-store");
    assert.equal(map["CDN-Cache-Control"], "no-store");
  });

  it("omits installer when policy has none, and routes per-platform installer through CN (123 Pan) vs Global (GitHub)", async () => {
    const mod = await importCamCoreManifest();

    // Backward compatibility: no installer in policy -> no installer key in payload
    const withoutInstaller = await withEnv(
      { CAMCORE_RELEASE_POLICY_JSON: JSON.stringify(makeSamplePolicy()) },
      () => mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.equal(withoutInstaller.installer, undefined);

    const policy = makeSamplePolicy();
    policy.installer = {
      version: "1.2.0",
      release_tag: "camcore-installer-v1.2.0",
      windows_x64: {
        filename: "camcore-installer-windows-x64.zip",
        cn_path: "installer/camcore-installer-windows-x64.zip",
        github_asset: "camcore-installer-windows-x64.zip",
        size: 18 * 1024 * 1024,
        sha256: "a".repeat(64),
        exe_rel_path: "camcore-installer.exe",
      },
      macos_arm64: {
        filename: "camcore-installer-macos-arm64.zip",
        cn_path: "installer/camcore-installer-macos-arm64.zip",
        github_asset: "camcore-installer-macos-arm64.zip",
        size: 22 * 1024 * 1024,
        sha256: "b".repeat(64),
        exe_rel_path: "CamCore Installer.app/Contents/MacOS/camcore-installer",
      },
      linux_x64: {
        version: "1.2.1",
        filename: "camcore-installer-linux-x64.zip",
        cn_path: "installer/camcore-installer-linux-x64.zip",
        github_asset: "camcore-installer-linux-x64.zip",
        size: 16 * 1024 * 1024,
        sha256: "c".repeat(64),
        exe_rel_path: "camcore-installer",
      },
    };
    const policyJson = JSON.stringify(policy);

    // CN proxy mode
    const cnProxy = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: policyJson }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "CN" }))
    );
    assert.ok(cnProxy.installer);
    assert.deepEqual(cnProxy.installer.windows_x64, {
      version: "1.2.0",
      filename: "camcore-installer-windows-x64.zip",
      size: 18 * 1024 * 1024,
      sha256: "a".repeat(64),
      url: "https://www.niyien.test/api/download/content/camcore-installer-v1.2.0/installer/camcore-installer-windows-x64.zip",
      exe_rel_path: "camcore-installer.exe",
    });
    assert.equal(cnProxy.installer.linux_x64.version, "1.2.1");

    // CN direct mode
    const cnDirect = await withEnv(
      { CAMCORE_RELEASE_POLICY_JSON: policyJson, CAMCORE_CN_DOWNLOAD_MODE: "direct" },
      () => mod.buildCamCoreManifestPayload(makeReq({ country: "CN" }))
    );
    assert.equal(
      cnDirect.installer.macos_arm64.url,
      "https://1846941948.cdn.123clouddisk.com/1846941948/releases/camcore-installer-v1.2.0/installer/camcore-installer-macos-arm64.zip"
    );

    // CN api mode
    const cnApi = await withEnv(
      { CAMCORE_RELEASE_POLICY_JSON: policyJson, CAMCORE_CN_DOWNLOAD_MODE: "api" },
      () => mod.buildCamCoreManifestPayload(makeReq({ country: "CN" }))
    );
    assert.equal(
      cnApi.installer.windows_x64.url,
      "https://pan123-api.example.test/camcore-installer-v1.2.0/installer/camcore-installer-windows-x64.zip"
    );

    // Global -> GitHub Releases
    const globalPayload = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: policyJson }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.equal(
      globalPayload.installer.windows_x64.url,
      "https://github.com/NiYien/gyroflow/releases/download/camcore-installer-v1.2.0/camcore-installer-windows-x64.zip"
    );
    assert.equal(
      globalPayload.installer.macos_arm64.exe_rel_path,
      "CamCore Installer.app/Contents/MacOS/camcore-installer"
    );
  });

  it("enforces forbidden stock-firmware filename, traversal, and size guards on installer entries", async () => {
    const mod = await importCamCoreManifest();
    const policy = makeSamplePolicy();
    policy.installer = {
      version: "1.2.0",
      release_tag: "camcore-installer-v1.2.0",
      windows_x64: {
        filename: "S5___V29.bin",
        size: 1024,
        sha256: "a".repeat(64),
        exe_rel_path: "camcore-installer.exe",
      },
      macos_arm64: {
        filename: "camcore-installer-macos-arm64.zip",
        size: 1024,
        sha256: "b".repeat(64),
        exe_rel_path: "../escape/camcore-installer",
      },
      macos_x64: {
        filename: "MC801.upd",
        size: 1024,
        sha256: "c".repeat(64),
        exe_rel_path: "camcore-installer",
      },
      linux_x64: {
        filename: "camcore-installer-linux-x64.zip",
        size: 300 * 1024 * 1024, // exceeds 256 MB cap
        sha256: "d".repeat(64),
        exe_rel_path: "camcore-installer",
      },
    };

    const payload = await withEnv({ CAMCORE_RELEASE_POLICY_JSON: JSON.stringify(policy) }, () =>
      mod.buildCamCoreManifestPayload(makeReq({ country: "US" }))
    );
    assert.equal(payload.installer, undefined);
    // Targets remain unaffected
    assert.ok(payload.targets.panasonic_dc_s5_v290);
  });
});
