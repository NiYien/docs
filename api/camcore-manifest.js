// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 CamCore Project. Clean-Room Implementation.

import { getGeo } from "./_geo";
import { buildDirectLinkUrl, signDirectLinkUrl } from "./_direct-link";
import { resolvePan123ReleaseDownloadUrl } from "./_pan123";

export const CLOUD_MANIFEST_SCHEMA_VERSION = "camcore.cloud_manifest.v1";
export const MAX_CAMCORE_ASSET_BYTES = 5 * 1024 * 1024;
export const MAX_CAMCORE_INSTALLER_BYTES = 256 * 1024 * 1024;

const DEFAULT_GLOBAL_RELEASE_BASE = "https://github.com/NiYien/gyroflow/releases/download";
const DEFAULT_CN_COUNTRIES = ["CN"];

const SHA256_RE = /^[a-fA-F0-9]{64}$/;
const KEY_ID_RE = /^[A-Za-z0-9._:-]{1,64}$/;
const TARGET_ID_RE = /^[a-z0-9][a-z0-9_-]{1,63}$/;
const INSTALLER_PLATFORM_RE = /^[a-z0-9][a-z0-9_-]{1,31}$/;
const INSTALLER_META_KEYS = new Set([
  "version",
  "release_tag",
  "cn_tag",
  "github_tag",
  "global_release_base",
  "platforms",
  "changelog",
  "changelogs",
]);
const FORBIDDEN_STOCK_PATTERNS = [
  /^s5___v\d+\.bin$/i,
  /^mc801[a-z0-9_-]*\.upd$/i,
  /\.upd$/i,
];

const PACKAGE_SCHEMA_BY_KIND = {
  sd_bundle: "camcore.sd_bundle.v2",
  base_patch: "camcore.base_patch.v2",
  ram_live: "camcore.ram_live.v2",
};

export default async function handler(req, res) {
  // Geo-specific responses must never be stored in shared CDN caches.
  res.setHeader("Cache-Control", "private, max-age=300");
  res.setHeader("Vercel-CDN-Cache-Control", "no-store");
  res.setHeader("CDN-Cache-Control", "no-store");

  if (req.method !== "GET") {
    res.setHeader("Allow", "GET");
    return res.status(405).json({ error: "Method Not Allowed" });
  }

  return res.status(200).json(await buildCamCoreManifestPayload(req));
}

export function isForbiddenStockFirmwareAsset(filename, size, maxBytes = MAX_CAMCORE_ASSET_BYTES) {
  const numericSize = Number(size);
  if (!Number.isSafeInteger(numericSize) || numericSize <= 0 || numericSize > maxBytes) {
    return true;
  }

  const raw = String(filename || "").trim();
  if (!raw) {
    return true;
  }

  const segments = raw.split(/[\\/]+/).filter(Boolean);
  if (!segments.length || segments.some((seg) => seg === "." || seg === "..")) {
    return true;
  }

  for (const seg of segments) {
    if (FORBIDDEN_STOCK_PATTERNS.some((pattern) => pattern.test(seg))) {
      return true;
    }
  }
  return false;
}

export function getCamCoreRoutingConfig() {
  const cnCountries =
    parseStringListEnv("CAMCORE_CN_COUNTRIES_JSON", true) ||
    parseStringListEnv("CAMCORE_CN_COUNTRIES", false) ||
    parseStringListEnv("NIYIEN_CN_COUNTRIES_JSON", true) ||
    parseStringListEnv("NIYIEN_CN_COUNTRIES", false) ||
    DEFAULT_CN_COUNTRIES;

  const cnDownloadMode = String(process.env.CAMCORE_CN_DOWNLOAD_MODE || "proxy")
    .trim()
    .toLowerCase();

  return {
    globalBase: stripTrailingSlash(
      process.env.CAMCORE_GLOBAL_RELEASE_BASE || DEFAULT_GLOBAL_RELEASE_BASE
    ),
    cnDownloadMode:
      cnDownloadMode === "direct" || cnDownloadMode === "api" ? cnDownloadMode : "proxy",
    cnCountries: new Set(cnCountries.map((item) => item.toUpperCase())),
  };
}

export function selectCamCoreSourceForCountry(country) {
  const routing = getCamCoreRoutingConfig();
  const normalizedCountry = String(country || "").trim().toUpperCase() || "US";
  const isCn = routing.cnCountries.has(normalizedCountry);

  return {
    country: normalizedCountry,
    region: isCn ? "cn" : "global",
    selectedSource: isCn ? "cn" : "global",
    downloadProvider: isCn ? "pan123" : "github",
    globalBase: routing.globalBase,
    cnDownloadMode: routing.cnDownloadMode,
  };
}

export function loadCamCoreReleasePolicy() {
  // Intentionally read ONLY CAMCORE_RELEASE_POLICY_JSON (never NIYIEN_RELEASE_POLICY_JSON)
  // so CamCore release metadata stays isolated from the main app policy env budget.
  const raw = String(process.env.CAMCORE_RELEASE_POLICY_JSON || "").trim();
  if (!raw) {
    return { targets: {}, installer: null };
  }

  const parsed = safeJsonParse(raw, null);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return { targets: {}, installer: null };
  }

  const targets = {};
  if (parsed.targets && typeof parsed.targets === "object" && !Array.isArray(parsed.targets)) {
    for (const [rawId, entry] of Object.entries(parsed.targets)) {
      const targetId = String(rawId || "").trim().toLowerCase();
      if (!TARGET_ID_RE.test(targetId) || !entry || typeof entry !== "object" || Array.isArray(entry)) {
        continue;
      }
      targets[targetId] = entry;
    }
  }

  const installer =
    parsed.installer && typeof parsed.installer === "object" && !Array.isArray(parsed.installer)
      ? parsed.installer
      : null;

  return { targets, installer };
}

export async function buildCamCoreManifestPayload(req) {
  const geo = await getGeo(req, { fallbackCountry: "US" });
  const country = geo.country || "US";
  const source = selectCamCoreSourceForCountry(country);
  const channel = normalizeRequestedChannel(req?.query);
  const requestedTarget = String(req?.query?.target || "").trim().toLowerCase();
  const policy = loadCamCoreReleasePolicy();

  const resolvedTargets = {};
  for (const [targetId, rawTarget] of Object.entries(policy.targets)) {
    if (requestedTarget && targetId !== requestedTarget) {
      continue;
    }

    const builtTarget = await buildTargetRelease(req, targetId, rawTarget, source, channel);
    if (builtTarget) {
      resolvedTargets[targetId] = builtTarget;
    }
  }

  const resolvedInstaller = await buildInstallerSection(req, policy.installer, source);

  const payload = {
    schema_version: CLOUD_MANIFEST_SCHEMA_VERSION,
    generated_at: new Date().toISOString(),
    country: source.country,
    country_source: geo.source || "",
    city: geo.city || "Unknown",
    region: source.region,
    selected_source: source.selectedSource,
    download_provider: source.downloadProvider,
    channel,
    targets: resolvedTargets,
  };
  if (resolvedInstaller && Object.keys(resolvedInstaller).length > 0) {
    payload.installer = resolvedInstaller;
  }
  return payload;
}

async function buildInstallerSection(req, rawInstaller, source) {
  if (!rawInstaller || typeof rawInstaller !== "object" || Array.isArray(rawInstaller)) {
    return null;
  }

  const platformContainer =
    rawInstaller.platforms &&
    typeof rawInstaller.platforms === "object" &&
    !Array.isArray(rawInstaller.platforms)
      ? rawInstaller.platforms
      : rawInstaller;

  const resolved = {};
  for (const [rawPlatformKey, rawEntry] of Object.entries(platformContainer)) {
    const platformKey = String(rawPlatformKey || "").trim().toLowerCase();
    if (
      INSTALLER_META_KEYS.has(platformKey) ||
      !INSTALLER_PLATFORM_RE.test(platformKey) ||
      !rawEntry ||
      typeof rawEntry !== "object" ||
      Array.isArray(rawEntry)
    ) {
      continue;
    }

    const built = await buildInstallerEntry(req, rawInstaller, rawEntry, source);
    if (built) {
      resolved[platformKey] = built;
    }
  }

  return Object.keys(resolved).length > 0 ? resolved : null;
}

async function buildInstallerEntry(req, rawInstaller, rawEntry, source) {
  const version = String(rawEntry.version || rawInstaller.version || "").trim();
  const filename = String(rawEntry.filename || "").trim();
  const sha256 = String(rawEntry.sha256 || "").trim().toLowerCase();
  const size = Number(rawEntry.size);
  const exeRelPath = normalizeInstallerExeRelPath(rawEntry.exe_rel_path);
  const cnPath = String(rawEntry.cn_path || rawEntry.path || filename).trim();
  const githubAsset = String(rawEntry.github_asset || basename(filename)).trim();

  if (!version || !exeRelPath || !SHA256_RE.test(sha256)) {
    return null;
  }

  if (
    isForbiddenStockFirmwareAsset(filename, size, MAX_CAMCORE_INSTALLER_BYTES) ||
    isForbiddenStockFirmwareAsset(cnPath, size, MAX_CAMCORE_INSTALLER_BYTES) ||
    isForbiddenStockFirmwareAsset(githubAsset, size, MAX_CAMCORE_INSTALLER_BYTES) ||
    isForbiddenStockFirmwareAsset(exeRelPath, 1, MAX_CAMCORE_INSTALLER_BYTES)
  ) {
    return null;
  }

  const targetScope = {
    release_tag: rawEntry.release_tag || rawInstaller.release_tag || "",
    cn_tag: rawEntry.cn_tag || rawInstaller.cn_tag || "",
    github_tag: rawEntry.github_tag || rawInstaller.github_tag || "",
    global_release_base: rawEntry.global_release_base || rawInstaller.global_release_base || "",
  };

  const url = await resolveAssetUrl(req, targetScope, rawEntry, rawEntry, source, cnPath, githubAsset);
  if (!url) {
    return null;
  }

  return {
    version,
    filename,
    size,
    sha256,
    url,
    exe_rel_path: exeRelPath,
  };
}

function normalizeInstallerExeRelPath(value) {
  const raw = String(value || "").trim();
  if (!raw || raw.startsWith("/") || raw.startsWith("\\") || /^[A-Za-z]:/.test(raw) || raw.includes("\0")) {
    return "";
  }
  return normalizeRelativePath(raw);
}

async function buildTargetRelease(req, targetId, rawTarget, source, channel) {
  const targetMeta = {
    target_id: targetId,
    brand: String(rawTarget.brand || "").trim().toLowerCase(),
    model_code: String(rawTarget.model_code || "").trim(),
    display_name: String(rawTarget.display_name || "").trim(),
    fw_version: String(rawTarget.fw_version || "").trim(),
    fw_version_word: String(rawTarget.fw_version_word || "").trim(),
    release_tag: String(rawTarget.release_tag || "").trim(),
  };

  if (!targetMeta.brand || !targetMeta.model_code || !targetMeta.fw_version) {
    return null;
  }

  const sdBundle = await buildPackageEntry(req, rawTarget, rawTarget.sd_bundle, "sd_bundle", source, channel);
  const basePatch = await buildPackageEntry(req, rawTarget, rawTarget.base_patch, "base_patch", source, channel);
  const ramLive = await buildPackageEntry(req, rawTarget, rawTarget.ram_live, "ram_live", source, channel);

  if (!sdBundle && !basePatch && !ramLive) {
    return null;
  }

  const result = { ...targetMeta };
  if (sdBundle) {
    result.sd_bundle = sdBundle;
  }
  if (basePatch) {
    result.base_patch = basePatch;
  }
  if (ramLive) {
    result.ram_live = ramLive;
  }
  return result;
}

async function buildPackageEntry(req, rawTarget, rawPkg, kind, source, requestedChannel) {
  if (!rawPkg || typeof rawPkg !== "object" || Array.isArray(rawPkg)) {
    return null;
  }

  const expectedSchema = PACKAGE_SCHEMA_BY_KIND[kind];
  const schemaVersion = String(rawPkg.schema_version || expectedSchema).trim();
  if (schemaVersion !== expectedSchema) {
    return null;
  }

  const version = String(rawPkg.version || "").trim();
  if (!version) {
    return null;
  }

  const signing = validatePackageSigning(rawPkg, requestedChannel);
  if (!signing) {
    return null;
  }

  const manifestRef = await buildAssetRef(req, rawTarget, rawPkg, rawPkg.manifest, source, {
    includeRole: false,
  });
  if (!manifestRef) {
    return null;
  }

  if (!Array.isArray(rawPkg.files) || rawPkg.files.length === 0) {
    return null;
  }

  const files = [];
  for (const rawFile of rawPkg.files) {
    const fileRef = await buildAssetRef(req, rawTarget, rawPkg, rawFile, source, {
      includeRole: true,
    });
    if (!fileRef) {
      // Fail-closed: never serve a partial or stock-firmware-tainted package.
      return null;
    }
    files.push(fileRef);
  }

  const pkg = {
    schema_version: schemaVersion,
    version,
    signing_channel: signing.signing_channel,
    ...(signing.key_id ? { key_id: signing.key_id } : {}),
    ...(signing.signing_pubkey_ed25519_hex
      ? { signing_pubkey_ed25519_hex: signing.signing_pubkey_ed25519_hex }
      : {}),
    ...(signing.signature ? { signature: signing.signature } : {}),
    manifest: manifestRef,
    files,
  };

  if (typeof rawPkg.patch_id === "string" && rawPkg.patch_id.trim()) {
    pkg.patch_id = rawPkg.patch_id.trim();
  }
  if (typeof rawPkg.changelog === "string" && rawPkg.changelog.trim()) {
    pkg.changelog = rawPkg.changelog.trim();
  }
  const changelogs = normalizeChangelogs(rawPkg.changelogs);
  if (Object.keys(changelogs).length > 0) {
    pkg.changelogs = changelogs;
  }
  return pkg;
}

function validatePackageSigning(rawPkg, requestedChannel) {
  const signingChannel = String(rawPkg.signing_channel || "unsigned_dev").trim();

  if (signingChannel === "unsigned_dev") {
    if (requestedChannel === "release") {
      return null;
    }
    return { signing_channel: "unsigned_dev" };
  }

  if (signingChannel !== "release") {
    return null;
  }

  const keyId = String(rawPkg.key_id || "").trim();
  const pubHex = String(rawPkg.signing_pubkey_ed25519_hex || "").trim().toLowerCase();
  const sigB64 = String(rawPkg.signature || "").trim();

  if (!KEY_ID_RE.test(keyId) || !SHA256_RE.test(pubHex) || !isValidEd25519Base64(sigB64)) {
    return null;
  }

  return {
    signing_channel: "release",
    key_id: keyId,
    signing_pubkey_ed25519_hex: pubHex,
    signature: sigB64,
  };
}

async function buildAssetRef(req, rawTarget, rawPkg, rawAsset, source, { includeRole }) {
  if (!rawAsset || typeof rawAsset !== "object" || Array.isArray(rawAsset)) {
    return null;
  }

  const filename = String(rawAsset.filename || "").trim();
  const sha256 = String(rawAsset.sha256 || "").trim().toLowerCase();
  const size = Number(rawAsset.size);
  const cnPath = String(rawAsset.cn_path || rawAsset.path || filename).trim();
  const githubAsset = String(rawAsset.github_asset || basename(filename)).trim();

  if (!SHA256_RE.test(sha256)) {
    return null;
  }
  if (
    isForbiddenStockFirmwareAsset(filename, size) ||
    isForbiddenStockFirmwareAsset(cnPath, size) ||
    isForbiddenStockFirmwareAsset(githubAsset, size)
  ) {
    return null;
  }

  const url = await resolveAssetUrl(req, rawTarget, rawPkg, rawAsset, source, cnPath, githubAsset);
  if (!url) {
    return null;
  }

  const ref = {
    filename,
    size,
    sha256,
    url,
  };

  if (includeRole) {
    const role = String(rawAsset.role || "").trim();
    if (!role) {
      return null;
    }
    ref.role = role;
    if (typeof rawAsset.sd_path === "string" && rawAsset.sd_path.trim()) {
      const sdPath = rawAsset.sd_path.trim();
      if (isForbiddenStockFirmwareAsset(sdPath, size)) {
        return null;
      }
      ref.sd_path = sdPath;
    }
    if (typeof rawAsset.name === "string" && rawAsset.name.trim()) {
      ref.name = rawAsset.name.trim();
    }
    if (typeof rawAsset.mod_id === "string" && rawAsset.mod_id.trim()) {
      ref.mod_id = rawAsset.mod_id.trim();
    }
    if (typeof rawAsset.version === "string" && rawAsset.version.trim()) {
      ref.version = rawAsset.version.trim();
    }
  }

  return ref;
}

async function resolveAssetUrl(req, rawTarget, rawPkg, rawAsset, source, cnPath, githubAsset) {
  if (source.region === "cn") {
    const explicitCn = String(rawAsset.cn_url || "").trim();
    if (explicitCn) {
      return validateExplicitAssetUrl(req, explicitCn);
    }

    const cnTag = normalizeTagSegment(rawPkg.cn_tag || rawTarget.cn_tag || rawTarget.release_tag);
    const relPath = normalizeRelativePath(cnPath);
    if (!cnTag || !relPath) {
      return "";
    }

    if (source.cnDownloadMode === "direct") {
      try {
        return signDirectLinkUrl(buildDirectLinkUrl(cnTag, relPath));
      } catch (error) {
        return "";
      }
    }

    if (source.cnDownloadMode === "api") {
      try {
        return await resolvePan123ReleaseDownloadUrl(cnTag, relPath);
      } catch (error) {
        return "";
      }
    }

    const encodedTag = encodeURIComponent(cnTag);
    const encodedPath = relPath.split("/").map((seg) => encodeURIComponent(seg)).join("/");
    return `${getDownloadApiBase(req)}/content/${encodedTag}/${encodedPath}`;
  }

  const explicitGlobal = String(rawAsset.global_url || "").trim();
  if (explicitGlobal) {
    return validateExplicitAssetUrl(req, explicitGlobal);
  }

  const globalBase = stripTrailingSlash(
    rawPkg.global_release_base || rawTarget.global_release_base || source.globalBase
  );
  const ghTag = normalizeTagSegment(rawPkg.github_tag || rawTarget.github_tag || rawTarget.release_tag);
  const assetName = basename(githubAsset);
  if (!globalBase || !ghTag || !assetName) {
    return "";
  }
  return `${globalBase}/${encodeURIComponent(ghTag)}/${encodeURIComponent(assetName)}`;
}

function normalizeRequestedChannel(query) {
  const raw = String(query?.channel || "").trim().toLowerCase();
  if (raw === "dev" || String(query?.include_dev || "").trim() === "1") {
    return "dev";
  }
  return "release";
}

function isValidEd25519Base64(value) {
  if (!value || !/^[A-Za-z0-9+/]+={0,2}$/.test(value)) {
    return false;
  }
  try {
    const decoded = Buffer.from(value, "base64");
    return decoded.length === 64 && decoded.toString("base64") === value;
  } catch (error) {
    return false;
  }
}

function normalizeChangelogs(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const result = {};
  for (const [code, text] of Object.entries(value)) {
    if (typeof code === "string" && code.trim() && typeof text === "string" && text.trim()) {
      result[code.trim()] = text.trim();
    }
  }
  return result;
}

function normalizeTagSegment(value) {
  const tag = String(value || "").trim();
  if (!tag || tag.includes("/") || tag.includes("\\") || tag === "." || tag === "..") {
    return "";
  }
  return tag;
}

function normalizeRelativePath(value) {
  const parts = String(value || "")
    .replace(/\\/g, "/")
    .split("/")
    .map((item) => item.trim())
    .filter(Boolean);
  if (!parts.length || parts.some((item) => item === "." || item === "..")) {
    return "";
  }
  return parts.join("/");
}

function basename(value) {
  const normalized = normalizeRelativePath(value);
  if (!normalized) {
    return "";
  }
  const parts = normalized.split("/");
  return parts[parts.length - 1] || "";
}

function safeJsonParse(value, fallback = null) {
  try {
    return JSON.parse(value);
  } catch (error) {
    return fallback;
  }
}

function parseStringListEnv(name, expectJson) {
  const raw = String(process.env[name] || "").trim();
  if (!raw) {
    return null;
  }
  if (expectJson) {
    const parsed = safeJsonParse(raw, null);
    if (Array.isArray(parsed)) {
      return parsed.map((item) => String(item || "").trim()).filter(Boolean);
    }
    return null;
  }
  return raw
    .split(/[\s,]+/)
    .map((item) => item.trim())
    .filter(Boolean);
}

function stripTrailingSlash(value) {
  return String(value || "").trim().replace(/\/+$/, "");
}

function getRequestOrigin(req) {
  const host = String(req?.headers?.host || "").trim();
  const protocol = String(req?.headers?.["x-forwarded-proto"] || "https")
    .split(",")[0]
    .trim();
  if (!host) {
    return "https://www.niyien.com";
  }
  return `${protocol || "https"}://${host}`;
}

function getDownloadApiBase(req) {
  const envBase = stripTrailingSlash(
    process.env.CAMCORE_DOWNLOAD_API_BASE || process.env.NIYIEN_DOWNLOAD_API_BASE || ""
  );
  if (envBase) {
    if (/^https?:\/\//i.test(envBase)) {
      return envBase;
    }
    const origin = stripTrailingSlash(getRequestOrigin(req));
    return envBase.startsWith("/") ? `${origin}${envBase}` : `${origin}/${envBase}`;
  }
  return `${stripTrailingSlash(getRequestOrigin(req))}/api/download`;
}

function toAbsoluteUrl(req, value) {
  const raw = String(value || "").trim();
  if (!raw) {
    return "";
  }
  if (/^https?:\/\//i.test(raw)) {
    return raw;
  }
  if (raw.startsWith("/")) {
    return `${stripTrailingSlash(getRequestOrigin(req))}${raw}`;
  }
  return "";
}

function validateExplicitAssetUrl(req, value) {
  const absolute = toAbsoluteUrl(req, value);
  if (!absolute) {
    return "";
  }
  try {
    const parsed = new URL(absolute);
    if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
      return "";
    }
    const decodedPath = decodeURIComponent(parsed.pathname || "");
    if (isForbiddenStockFirmwareAsset(decodedPath, 1)) {
      return "";
    }
    return absolute;
  } catch (error) {
    return "";
  }
}
