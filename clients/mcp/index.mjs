#!/usr/bin/env node
/**
 * browser-pool MCP — lazy-acquire a remote Chromium pod from the allocator,
 * drive it via Playwright CDP, optionally offload to a human via the noVNC
 * magic-link.
 *
 * Lifecycle:
 *   - MCP startup: NO pod acquired (lazy).
 *   - First `browser_*` tool call: POST allocator/acquire -> Playwright
 *     connectOverCDP -> ready.
 *   - CDP transport dies under a live lease (tunnel blip): the next
 *     `browser_*` call re-dials the SAME pod and restores the tab it was on.
 *     The pod, its profile and every open page survive; only our socket was
 *     lost. Falls back to a fresh pod only if the lease is gone server-side.
 *   - Idle for BROWSER_POOL_IDLE_RELEASE_MS (default 25 min): auto-release.
 *     PAUSED while a user-help session is open or a browser_hold is active.
 *   - Heartbeat: while a lease is held, POST allocator/extend keeps the
 *     server-side TTL rolling, so the pod is freed N seconds after the client
 *     goes quiet rather than at a fixed wall-clock hour.
 *   - SIGTERM / SIGINT / process exit: release lease (best-effort).
 *
 * Required env (no default — you MUST set one of):
 *   BROWSER_POOL_URL               full allocator URL, e.g. https://allocator.example.com
 *                                  (alias: ALLOCATOR_URL)
 *
 * Auth — pick one (first that resolves wins):
 *   BROWSER_TOKEN                  "<client_id>:<client_secret>" colon-separated
 *   ALLOCATOR_SERVICE_TOKEN_FILE   path to JSON file; default ~/.config/browser-pool/service-token.json
 *                                  shape: {"CF_ACCESS_CLIENT_ID":"…","CF_ACCESS_CLIENT_SECRET":"…"}
 *
 * Optional:
 *   BROWSER_POOL_TIER              未設定時跟 allocator 預設
 *   BROWSER_POOL_ACQUIRE_TTL       default 3600 (seconds)
 *   BROWSER_POOL_IDLE_RELEASE_MS   default 1500000 (25 minutes); 0 disables the idle reaper
 *   BROWSER_POOL_HEARTBEAT_TTL     default 900 (seconds granted per /extend)
 */

import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";
import { chromium } from "playwright-core";
import { readFileSync, existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

// --------------------------------------------------------------------------- //
//  Config                                                                     //
// --------------------------------------------------------------------------- //
const ALLOCATOR = process.env.BROWSER_POOL_URL || process.env.ALLOCATOR_URL;
if (!ALLOCATOR) {
  console.error("[browser-pool] FATAL: set BROWSER_POOL_URL (e.g. https://allocator.example.com)");
  process.exit(2);
}
const TOKEN_FILE =
  process.env.ALLOCATOR_SERVICE_TOKEN_FILE ||
  join(homedir(), ".config", "browser-pool", "service-token.json");
const TIER = process.env.BROWSER_POOL_TIER || undefined;
const ACQUIRE_TTL = Number(process.env.BROWSER_POOL_ACQUIRE_TTL || 3600);
// 25 min, not 5. The risk is asymmetric: a lease left lying around costs a busy
// pod until the allocator's own ceiling, while a lease reaped out from under a
// human costs them a half-finished login. 5 minutes was short enough that simply
// handing someone a viewer link and waiting for them tripped it (2026-08-27).
// Set to 0 to disable the client-side reaper entirely and rely on the allocator.
const IDLE_RELEASE_MS = Number(
  process.env.BROWSER_POOL_IDLE_RELEASE_MS ?? 25 * 60 * 1000
);
const IDLE_CHECK_MS = 30_000;
// Seconds of life each /extend asks for. Small on purpose: it bounds how long a
// pod stays claimed after this process dies without releasing.
const HEARTBEAT_TTL = Number(process.env.BROWSER_POOL_HEARTBEAT_TTL || 900);
// Renew once the lease has less than this left, rather than on every tick.
const EXTEND_MARGIN_MS = 5 * 60 * 1000;

// CF Access service-token headers. Resolution order:
//   1. BROWSER_TOKEN env (colon-separated "client_id:client_secret")
//   2. JSON file at ALLOCATOR_SERVICE_TOKEN_FILE / default path
let CF_HEADERS = {};
if (process.env.BROWSER_TOKEN) {
  const colon = process.env.BROWSER_TOKEN.indexOf(":");
  if (colon < 0) {
    console.error("[browser-pool] FATAL: BROWSER_TOKEN must be in '<client_id>:<client_secret>' form");
    process.exit(2);
  }
  CF_HEADERS = {
    "CF-Access-Client-Id": process.env.BROWSER_TOKEN.slice(0, colon),
    "CF-Access-Client-Secret": process.env.BROWSER_TOKEN.slice(colon + 1),
  };
} else if (existsSync(TOKEN_FILE)) {
  try {
    const t = JSON.parse(readFileSync(TOKEN_FILE, "utf8"));
    CF_HEADERS = {
      "CF-Access-Client-Id": t.CF_ACCESS_CLIENT_ID,
      "CF-Access-Client-Secret": t.CF_ACCESS_CLIENT_SECRET,
    };
  } catch (e) {
    console.error(`[browser-pool] failed to read ${TOKEN_FILE}: ${e.message}`);
  }
} else {
  console.error(`[browser-pool] no BROWSER_TOKEN env or token file at ${TOKEN_FILE} — allocator calls will fail with 302 if Access is enforced`);
}

// --------------------------------------------------------------------------- //
//  State                                                                      //
// --------------------------------------------------------------------------- //
let lease = null;           // { lease_id, pod, cdp_url, view_url, expires_at }
let browser = null;         // Playwright Browser (CDP-connected)
let context = null;         // BrowserContext
let page = null;            // currently focused Page
let lastActivityMs = Date.now();
let helpFlags = {};         // help_id -> { reason, started_at, condition }
let holdUntilMs = 0;        // browser_hold: keep the lease alive until this ms
let vauth = null;           // { id, cdp, page, name } CDP virtual authenticator

const log = (msg) => console.error(`[browser-pool ${new Date().toISOString()}] ${msg}`);

const isHelpModeActive = () => Object.keys(helpFlags).length > 0;
const isHoldActive = () => Date.now() < holdUntilMs;

// --------------------------------------------------------------------------- //
//  Allocator client                                                           //
// --------------------------------------------------------------------------- //
async function allocatorAcquire(profile) {
  const body = { ttl: ACQUIRE_TTL, tier: TIER };
  if (profile) body.profile = profile;
  const r = await fetch(`${ALLOCATOR}/acquire`, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...CF_HEADERS },
    body: JSON.stringify(body),
  });
  if (r.status === 423) {
    const ra = r.headers.get("Retry-After") || "30";
    throw new Error(`pool_exhausted (retry after ${ra}s) — all browsers busy`);
  }
  if (r.status === 404 && profile) {
    throw new Error(`profile not found: ${profile}`);
  }
  if (!r.ok) {
    throw new Error(`allocator/acquire HTTP ${r.status}: ${(await r.text()).slice(0, 200)}`);
  }
  const j = await r.json();
  if (!j.cdp_url) throw new Error(`allocator did not return cdp_url — upgrade allocator to chrome-vnc tier`);
  return j;
}

async function allocatorRelease(leaseId, opts = {}) {
  const body = { lease_id: leaseId };
  if (opts.save_as) body.save_as = opts.save_as;
  if (opts.save_domain_filter) body.save_domain_filter = opts.save_domain_filter;
  if (opts.force) body.force = true;
  try {
    const r = await fetch(`${ALLOCATOR}/release`, {
      method: "POST",
      headers: { "Content-Type": "application/json", ...CF_HEADERS },
      body: JSON.stringify(body),
    });
    const j = await r.json().catch(() => ({}));
    // 409 = the allocator refused because a human has the viewer open.
    if (r.status === 409) return { refused: j?.detail ?? { error: "viewer_attached" } };
    return j;
  } catch (e) {
    log(`release of ${leaseId} failed: ${e.message}`);
    return {};
  }
}

// Is a human watching this lease's pod? Returns a count, or -1 when unknown
// (old/unreachable allocator) — callers must treat -1 as "not blocking" so a
// allocator hiccup can never wedge the client into never releasing.
async function allocatorViewers(leaseId) {
  try {
    const r = await fetch(`${ALLOCATOR}/viewers/${encodeURIComponent(leaseId)}`, {
      headers: { ...CF_HEADERS },
    });
    if (!r.ok) return -1;
    const j = await r.json().catch(() => ({}));
    return Number.isFinite(j?.viewers) ? j.viewers : -1;
  } catch {
    return -1;
  }
}

// Heartbeat: push the lease's server-side deadline out. Every failure mode is
// survivable — the allocator TTL remains the backstop, so a hiccup here can only
// shorten a session, never strand a pod.
//
// Returns {gone:true} for the one answer a caller must not treat as a hiccup:
// the allocator saying `lease_not_found`, i.e. the pod was reaped or handed to
// someone else. Anything else (409 max_session, an unreachable allocator, an
// older allocator with no /extend route at all — which 404s with FastAPI's
// generic "Not Found") returns null and means "assume the lease is still ours".
// Getting this backwards would let a reconnect dial into a stranger's session.
async function allocatorExtend(leaseId, ttl = HEARTBEAT_TTL) {
  try {
    const r = await fetch(`${ALLOCATOR}/extend`, {
      method: "POST",
      headers: { "Content-Type": "application/json", ...CF_HEADERS },
      body: JSON.stringify({ lease_id: leaseId, ttl }),
    });
    const j = await r.json().catch(() => ({}));
    if (r.status === 404) return { gone: j?.detail === "lease_not_found" };
    if (r.status === 409) {
      log(`extend refused (${j?.detail?.error || "max_session_exceeded"}) — lease will expire on schedule`);
      return null;
    }
    if (!r.ok) return null;
    if (lease && lease.lease_id === leaseId && j.expires_at) lease.expires_at = j.expires_at;
    return j;
  } catch {
    return null;
  }
}

// Is the lease close enough to its deadline to be worth renewing?
function leaseExpiringSoon() {
  const t = Date.parse(lease?.expires_at || "");
  if (!Number.isFinite(t)) return true;      // unknown deadline -> just renew
  return t - Date.now() < EXTEND_MARGIN_MS;
}

async function allocatorProfilesGet(path = "") {
  const r = await fetch(`${ALLOCATOR}/profiles${path}`, { headers: { ...CF_HEADERS } });
  if (!r.ok) throw new Error(`allocator/profiles${path} HTTP ${r.status}: ${(await r.text()).slice(0, 200)}`);
  return r.json();
}

async function allocatorProfileDelete(name) {
  const r = await fetch(`${ALLOCATOR}/profiles/${encodeURIComponent(name)}`, {
    method: "DELETE",
    headers: { ...CF_HEADERS },
  });
  if (!r.ok) throw new Error(`allocator profile DELETE HTTP ${r.status}: ${(await r.text()).slice(0, 200)}`);
  return r.json();
}

async function allocatorTrash(path = "", init = {}) {
  const r = await fetch(`${ALLOCATOR}/trash${path}`, {
    ...init,
    headers: { ...CF_HEADERS, ...(init.body ? { "Content-Type": "application/json" } : {}) },
  });
  if (!r.ok) throw new Error(`allocator/trash${path} HTTP ${r.status}: ${(await r.text()).slice(0, 200)}`);
  return r.json();
}

async function allocatorPasskeys(path = "", init = {}) {
  const r = await fetch(`${ALLOCATOR}/passkeys${path}`, {
    ...init,
    headers: { ...CF_HEADERS, ...(init.body ? { "Content-Type": "application/json" } : {}) },
  });
  if (!r.ok) throw new Error(`allocator/passkeys${path} HTTP ${r.status}: ${(await r.text()).slice(0, 200)}`);
  return r.json();
}

async function allocatorVault(path = "", init = {}) {
  const r = await fetch(`${ALLOCATOR}/vault${path}`, {
    ...init,
    headers: { ...CF_HEADERS, ...(init.body ? { "Content-Type": "application/json" } : {}) },
  });
  const text = await r.text();
  let json = null;
  try { json = text ? JSON.parse(text) : {}; } catch {}
  if (!r.ok) {
    const detail = json?.detail ? JSON.stringify(json.detail) : text.slice(0, 200);
    throw new Error(`allocator/vault${path} HTTP ${r.status}: ${detail}`);
  }
  return json;
}

// --------------------------------------------------------------------------- //
//  Passkeys                                                                   //
// --------------------------------------------------------------------------- //
// A pod has no Bluetooth adapter and no TPM, so Chrome's hybrid transport (the
// "Use passkey from another device" QR flow, which needs BLE proximity) and any
// real platform authenticator are both permanently out of reach. The phone's
// own passkey cannot be moved either — its private key never leaves the secure
// enclave. What works is a CDP virtual authenticator: to the page it is an
// ordinary internal/platform authenticator, and its credentials export WITH the
// private key, so a passkey enrolled once can be replayed on every later lease.
//
// Scoped to the page whose CDP session created it, so it must be attached
// BEFORE the RP page calls navigator.credentials.*.
async function attachVirtualAuthenticator() {
  if (vauth && vauth.page === page && !page.isClosed()) return vauth;
  const cdp = await context.newCDPSession(page);
  await cdp.send("WebAuthn.enable", { enableUI: false });
  const { authenticatorId } = await cdp.send("WebAuthn.addVirtualAuthenticator", {
    options: {
      protocol: "ctap2",
      ctap2Version: "ctap2_1",
      transport: "internal",
      hasResidentKey: true,
      hasUserVerification: true,
      // The pod has no way to prompt for a fingerprint, so UV and presence are
      // pre-satisfied — otherwise every ceremony would hang until it timed out.
      isUserVerified: true,
      automaticPresenceSimulation: true,
    },
  });
  vauth = { id: authenticatorId, cdp, page, name: vauth?.name || null };
  log(`virtual authenticator attached id=${authenticatorId}`);
  return vauth;
}

// --------------------------------------------------------------------------- //
//  Browser lifecycle                                                          //
// --------------------------------------------------------------------------- //
// Profile-injection hint for the next lazy acquire. Set by browser_load_profile,
// consumed (and cleared) by ensureBrowser. If the lease already exists when
// browser_load_profile is called, we teardown+re-acquire to apply the change.
let pendingProfile = null;

// page.url() reads cached state, but a handle whose transport died can still
// throw. The URL is only a hint for re-focusing the right tab, so a failure here
// must never be the thing that costs us a reconnect.
function currentUrl() {
  try {
    return page?.url() ?? null;
  } catch {
    return null;
  }
}

// Dial a pod's CDP endpoint and adopt its context + page. `wantUrl` is the tab
// we were on before, so a reconnect lands back where we left off rather than on
// whichever target happens to be first (a pod mid-session usually also has an
// idle about:blank, and picking that one looks exactly like a lost session).
//
// Pass CF Access headers — when cdp_url is a CF Tunnel hostname, the WS upgrade
// needs the same auth as the REST allocator. (No effect when the operator's
// NodePort URL is used inside the tailnet.)
async function connectTo(cdpUrl, wantUrl = null) {
  browser = await chromium.connectOverCDP(cdpUrl, { headers: CF_HEADERS, noDefaults: true });
  context = browser.contexts()[0] || (await browser.newContext());
  const pages = context.pages();
  page =
    (wantUrl && pages.find((p) => p.url() === wantUrl)) ||
    pages.find((p) => p.url() !== "about:blank") ||
    pages[0] ||
    (await context.newPage());
}

async function ensureBrowser() {
  lastActivityMs = Date.now();
  if (browser?.isConnected()) return;

  // release 被拒或 transport 斷線，唔代表 server 上嘅 lease 已失效。
  if (lease && !pendingProfile) {
    const wantUrl = currentUrl();
    browser = context = page = null;
    const check = await allocatorExtend(lease.lease_id);
    if (check?.gone) {
      log(`lease=${lease.lease_id} no longer held server-side — cannot reconnect, acquiring a fresh pod`);
      lease = null;
    } else {
      try {
        await connectTo(lease.cdp_url, wantUrl);
        if (vauth) {
          log("virtual authenticator did not survive the old CDP session — re-attach with browser_passkey_attach before the next passkey prompt");
        }
        vauth = null;
        log(`reconnected pod=${lease.pod} lease=${lease.lease_id} url=${page.url()}`);
        return;
      } catch (e) {
        browser = context = page = null;
        throw new Error(`reconnect to pod=${lease.pod} failed: ${e.message} — lease preserved; retry`);
      }
    }
  }

  const useProfile = pendingProfile;
  pendingProfile = null;
  lease = await allocatorAcquire(useProfile);
  log(`acquired pod=${lease.pod} cdp=${lease.cdp_url} view=${lease.view_url}` +
      (lease.profile_injected ? ` profile=${useProfile} (${lease.profile_injected.cookies}c/${lease.profile_injected.origins}o)` : ""));
  await connectTo(lease.cdp_url);
}

// Refuse to tear down a session a human is in the middle of. Two independent
// signals, because either alone has a blind spot: help mode only fires if the
// agent actually called browser_request_user_help, and the viewer count only
// works if the allocator/sidecar are new enough to report it.
//
// Checked BEFORE browser.close() on purpose — closing first and asking after
// would already have destroyed the operator's login by the time we found out.
// After a human closes the viewer tab, cloudflared holds its origin
// connections open on a keep-alive for up to ~90s (measured 2026/08/24: 4
// sockets at +8s, 0 by ~+80s). Socket presence is deliberately the conservative
// signal — a false "someone is watching" only delays a release, while a false
// "nobody is watching" destroys a live login — so an explicit release waits out
// that tail instead of failing the call.
const RELEASE_VIEWER_WAIT_MS = parseInt(process.env.RELEASE_VIEWER_WAIT_MS || "45000", 10);
const VIEWER_POLL_MS = 5_000;

async function teardownBlockedBy(reason, opts) {
  if (opts.force) return null;
  if (isHelpModeActive()) {
    return { error: "help_mode_active", help_ids: Object.keys(helpFlags),
             hint: "a browser_request_user_help session is still open — call browser_wait_for_user_done first, or pass force:true" };
  }
  // Only a caller-driven release waits; the idle reaper returns immediately and
  // retries on its own schedule rather than holding the event loop.
  const deadline = Date.now() + (opts.waitForViewers ? RELEASE_VIEWER_WAIT_MS : 0);
  let n = await allocatorViewers(lease.lease_id);
  while (n > 0 && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, VIEWER_POLL_MS));
    n = await allocatorViewers(lease.lease_id);
  }
  if (n > 0) {
    return { error: "viewer_attached", viewers: n,
             hint: "a human has the noVNC viewer open — wait for them and retry, or pass force:true" };
  }
  return null;
}

async function teardown(reason, opts = {}) {
  if (!lease) return;
  const id = lease.lease_id;
  const blocked = await teardownBlockedBy(reason, opts);
  if (blocked) {
    log(`release (${reason}) lease=${id} REFUSED: ${blocked.error}`);
    return { ...lease, refused: blocked };
  }
  log(`release (${reason}) lease=${id}` + (opts.save_as ? ` save_as=${opts.save_as}` : ""));
  try {
    await browser?.close();
  } catch {}
  browser = context = page = null;
  vauth = null;
  const oldLease = lease;
  lease = null;
  helpFlags = {};
  const releaseResult = await allocatorRelease(id, opts);
  if (releaseResult?.refused) {
    // Server said no after we had already closed our CDP handle. Chromium is
    // relaunched by the pod watchdog; put the lease back so we retry later
    // rather than orphaning it.
    lease = oldLease;
    log(`release (${reason}) lease=${id} REFUSED by allocator: ${releaseResult.refused.error}`);
    return { ...oldLease, refused: releaseResult.refused };
  }
  return { ...oldLease, release_result: releaseResult };
}

// Idle reaper. Never forces: an idle agent is exactly the case where a human
// is quietly logging in through the viewer, so a refusal means wait, not push.
let idleRetryAfterMs = 0;
const IDLE_REFUSAL_BACKOFF_MS = 60_000;
const reaper = setInterval(async () => {
  if (!lease) return;
  // Heartbeat FIRST, and unconditionally — especially during help/hold, which is
  // exactly when nobody is calling tools and the old fixed TTL used to run out
  // mid-login.
  if (leaseExpiringSoon()) await allocatorExtend(lease.lease_id);
  if (!lease) return;             // released while we were awaiting
  if (isHelpModeActive()) return; // user is in the middle of helping — don't yank
  if (isHoldActive()) return;     // agent explicitly asked to keep this lease
  if (IDLE_RELEASE_MS <= 0) return;  // client-side reaper disabled by config
  if (Date.now() < idleRetryAfterMs) return;
  if (Date.now() - lastActivityMs > IDLE_RELEASE_MS) {
    const r = await teardown("idle");
    // Lease is kept on refusal; try again later instead of every IDLE_CHECK_MS.
    if (r?.refused) idleRetryAfterMs = Date.now() + IDLE_REFUSAL_BACKOFF_MS;
  }
}, IDLE_CHECK_MS);
reaper.unref();

// Shutdown handlers — best-effort release.
const shutdown = async (sig) => {
  log(`signal ${sig} received`);
  await teardown(sig);
  process.exit(0);
};
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("exit", () => {
  if (lease) {
    // synchronous fire-and-forget (best-effort)
    allocatorRelease(lease.lease_id).catch(() => {});
  }
});

// --------------------------------------------------------------------------- //
//  Tool definitions                                                           //
// --------------------------------------------------------------------------- //
const TOOLS = [
  {
    name: "browser_navigate",
    description: "Navigate the current tab to a URL. Triggers lazy acquire on first call.",
    inputSchema: {
      type: "object",
      required: ["url"],
      properties: {
        url: { type: "string", description: "Absolute URL" },
        wait_until: {
          type: "string",
          enum: ["load", "domcontentloaded", "networkidle", "commit"],
          default: "domcontentloaded",
        },
        timeout_ms: { type: "integer", default: 60000 },
      },
    },
  },
  {
    name: "browser_snapshot",
    description: "Return the current page's accessibility tree + URL + title. Token-efficient view of page state — prefer over screenshot when possible.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_take_screenshot",
    description: "Capture a PNG screenshot of the current page. Returns base64. Use when accessibility snapshot is insufficient.",
    inputSchema: {
      type: "object",
      properties: {
        full_page: { type: "boolean", default: false },
      },
    },
  },
  {
    name: "browser_click",
    description: "Click an element by CSS selector.",
    inputSchema: {
      type: "object",
      required: ["selector"],
      properties: {
        selector: { type: "string" },
        timeout_ms: { type: "integer", default: 30000 },
      },
    },
  },
  {
    name: "browser_type",
    description: "Type text into an input/textarea by CSS selector. Optionally press Enter to submit.",
    inputSchema: {
      type: "object",
      required: ["selector", "text"],
      properties: {
        selector: { type: "string" },
        text: { type: "string" },
        submit: { type: "boolean", default: false, description: "press Enter after typing" },
      },
    },
  },
  {
    name: "browser_press_key",
    description: "Press a keyboard key (e.g. 'Enter', 'Tab', 'Control+A').",
    inputSchema: {
      type: "object",
      required: ["key"],
      properties: { key: { type: "string" } },
    },
  },
  {
    name: "browser_evaluate",
    description: "Run a JavaScript expression in the page and return the result.",
    inputSchema: {
      type: "object",
      required: ["expression"],
      properties: { expression: { type: "string" } },
    },
  },
  {
    name: "browser_wait_for",
    description: "Wait for a condition: a selector to appear, a URL pattern, body text to appear, or a fixed time. Exactly one condition.",
    inputSchema: {
      type: "object",
      properties: {
        selector: { type: "string" },
        url: { type: "string", description: "URL pattern (regex)" },
        text: { type: "string", description: "text to wait for in the body" },
        time_ms: { type: "integer", description: "fixed sleep" },
        timeout_ms: { type: "integer", default: 30000 },
      },
    },
  },
  {
    name: "browser_get_url",
    description: "Return the current tab's URL.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_get_title",
    description: "Return the current tab's title.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_list_tabs",
    description: "List all open tabs in the current browser context.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_new_tab",
    description: "Open a new tab; optionally navigate it to a URL.",
    inputSchema: {
      type: "object",
      properties: { url: { type: "string" } },
    },
  },
  {
    name: "browser_switch_tab",
    description: "Switch focus to a different tab by index (0-based).",
    inputSchema: {
      type: "object",
      required: ["index"],
      properties: { index: { type: "integer" } },
    },
  },
  {
    name: "browser_close_tab",
    description: "Close a tab by index (defaults to current).",
    inputSchema: {
      type: "object",
      properties: { index: { type: "integer" } },
    },
  },
  {
    name: "browser_get_view_url",
    description: "Return the noVNC viewer URL for the active session (always callable; lazy-acquires if no active session). Share with the user when they need to see/take-over the browser.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_hold",
    description:
      "Keep this lease alive for N more minutes: pauses the client-side idle auto-release AND keeps the allocator's TTL renewed. Call it BEFORE handing the viewer to a human (login, 2FA, captcha, payment) or before any long stretch where you will not call another browser_* tool — otherwise the session can be reaped out from under them. Pass minutes: 0 to drop the hold. Bounded by the allocator's MAX_SESSION ceiling (see max_session_seconds in browser_get_session_info); browser_request_user_help already implies a hold until browser_wait_for_user_done returns.",
    inputSchema: {
      type: "object",
      properties: {
        minutes: {
          type: "number",
          description: "Minutes to hold from now (default 30). 0 clears the hold and resumes normal idle timing.",
        },
      },
    },
  },
  {
    name: "browser_get_session_info",
    description: "Return { active, lease_id, view_url, cdp_url, pod, current_url, idle_seconds, help_mode, holding, expires_at, viewers }. `viewers` > 0 means a human has the noVNC viewer open right now (-1 = unknown) — check it before releasing.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_request_user_help",
    description:
      "Signal that you need a human to interact with the browser (e.g. solve captcha, log in). Returns immediately with a view_url to share with the user. The idle reaper is paused AND the allocator lease is kept renewed until browser_wait_for_user_done finishes, so the session cannot be reaped mid-login. After calling this, paste view_url to the user (e.g. via your Telegram MCP) and then call browser_wait_for_user_done to sync. Do NOT just hand out browser_get_view_url and wait — that path has no such protection (use browser_hold if you need it).",
    inputSchema: {
      type: "object",
      required: ["reason"],
      properties: {
        reason: { type: "string", description: "Human-readable summary of what you need help with" },
        wait_for: {
          type: "object",
          description: "Default condition to use for the subsequent wait (overridable per call).",
          properties: {
            url_matches: { type: "string", description: "regex" },
            selector_present: { type: "string" },
            selector_disappears: { type: "string" },
            text_appears: { type: "string" },
          },
        },
      },
    },
  },
  {
    name: "browser_wait_for_user_done",
    description:
      "Block (with polling) until the user has finished helping, signalled by a condition on the page (url change, selector appear/disappear, text). Returns { outcome: satisfied|timeout, final_url, title }. Provide the help_id returned by browser_request_user_help.",
    inputSchema: {
      type: "object",
      required: ["help_id"],
      properties: {
        help_id: { type: "string" },
        condition: {
          type: "object",
          properties: {
            url_matches: { type: "string" },
            selector_present: { type: "string" },
            selector_disappears: { type: "string" },
            text_appears: { type: "string" },
          },
        },
        deadline_seconds: { type: "integer", default: 600 },
        poll_interval_ms: { type: "integer", default: 2000 },
      },
    },
  },
  {
    name: "browser_release",
    description: "Explicitly release the current lease (browser closed, pod returned to the pool). Next browser_* call will lazy-acquire again. Optionally dump the profile to a named store BEFORE the wipe. REFUSED (ok:false) while a human has the noVNC viewer open or a browser_request_user_help session is unfinished — releasing wipes the profile and kills the viewer, so it would destroy a login in progress. Wait for them, or pass force:true if you are certain nobody is using it.",
    inputSchema: {
      type: "object",
      properties: {
        save_as: { type: "string", description: "Save this lease's state as a named profile before releasing (allocator-side persistent store). Skipped on auto-release. Saves the FULL profile tarball — cookies + localStorage + IndexedDB — unless save_domain_filter is also set." },
        save_domain_filter: { type: "string", description: "Only save cookies whose domain contains this substring (e.g. 'facebook.com'). WARNING: this downgrades the save to the thin JSON format (cookies + localStorage ONLY) — IndexedDB is NOT captured, so sites that keep their session there come back logged out. Omit it unless you specifically need to scope the dump to one domain." },
        force: { type: "boolean", default: false, description: "Release even if a human currently has the viewer open / a help session unfinished. Destroys their in-progress session — only pass it when you know they are done." },
      },
    },
  },
  {
    name: "browser_load_profile",
    description: "Acquire a fresh lease with a named profile injected (full profile from the allocator's store: cookies + localStorage + IndexedDB for tarball profiles, cookies + localStorage only for legacy JSON ones). If a lease is already active it is released first — which fails if a human is currently using it. Use this when you need the agent to start out logged-in to a specific account.",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string", description: "Profile name as stored in allocator's /profiles store" },
      },
      required: ["name"],
    },
  },
  {
    name: "browser_list_profiles",
    description: "List named profiles in the allocator's profile store. Returns {profiles: [{name, size, modified}]}.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_delete_profile",
    description: "Delete a named profile from the allocator's profile store. Does NOT affect any active lease.",
    inputSchema: {
      type: "object",
      properties: { name: { type: "string" } },
      required: ["name"],
    },
  },
  {
    name: "browser_list_trash",
    description: "List profiles the allocator binned on recent releases and lease expiries. Every release and every TTL expiry snapshots the pod's profile here before wiping it, so a session you forgot to save with browser_release {save_as} is still recoverable for a short grace period (default 30 min). Returns {trash: [{id, pod, reason, size, age_s, expires_in_s, urls}], ttl_seconds, enabled}. Use `urls` (the last tabs that were open) to tell two entries apart, then browser_recover_profile to promote one to a named profile.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_recover_profile",
    description: "Promote a binned profile from the trash into a permanent named profile — the rescue for a login you forgot to save. Pass the `id` from browser_list_trash and the `name` to save it as; browser_load_profile can then use it like any other profile. Entries expire, so recover before `expires_in_s` runs out. Does not touch any active lease.",
    inputSchema: {
      type: "object",
      properties: {
        id: { type: "string", description: "Trash entry id from browser_list_trash" },
        name: { type: "string", description: "Profile name to save it as (overwrites an existing profile of that name)" },
      },
      required: ["id", "name"],
    },
  },
  {
    name: "browser_passkey_attach",
    description: "Give the current tab a software passkey authenticator (CDP virtual authenticator), optionally pre-loaded with a saved passkey set. Call this BEFORE navigating to the login/registration page — a page that has already called navigator.credentials.* will not see it. This is the ONLY way passkeys work in the pool: the pods have no Bluetooth, so Chrome's 'Use passkey from another device' QR flow can never complete, and a phone's existing passkey cannot be imported (its private key never leaves the secure enclave). Typical flow: log in with password once -> browser_passkey_attach -> enrol a NEW passkey on the site -> browser_passkey_save -> every later lease just attaches with the same name.",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string", description: "Passkey set to inject from the allocator store. Use the SAME name as the account's profile. Omit to start with an empty authenticator (for first-time enrolment)." },
      },
    },
  },
  {
    name: "browser_passkey_save",
    description: "Persist the credentials currently held by the attached virtual authenticator to the allocator store, so a later lease can replay them. Run this right after enrolling a passkey on a site — the authenticator lives in the browser process, so a profile save does NOT capture it and the credential is lost on release.",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string", description: "Name to save under (use the account's profile name)." },
      },
      required: ["name"],
    },
  },
  {
    name: "browser_passkey_list",
    description: "List saved passkey sets: {passkeys: [{name, count, rp_ids, modified}]}. rp_ids tells you which sites each set can sign in to.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_passkey_delete",
    description: "Delete a saved passkey set from the allocator store. Irreversible — the private keys are only there. Does not affect any active lease or the site-side credential.",
    inputSchema: {
      type: "object",
      properties: { name: { type: "string" } },
      required: ["name"],
    },
  },
  {
    name: "browser_list_secrets",
    description: "List saved web-login credentials metadata (names, labels, allowed_origins — never plaintext secrets) stored in the allocator Secure Store.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "browser_request_secret_input",
    description: "Create a one-time, human-SSO-gated mobile web form URL so the user can enter a website's username/password directly into the encrypted Secure Store without pasting credentials into chat. Holds any active browser lease while waiting. Never ask for Tier-0 secrets (banking, master passwords, TOTP seeds).",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string", description: "Stable credential key (e.g. penana-main), letters/digits/._-." },
        label: { type: "string", description: "Human-readable label shown on the card (e.g. Penana Login)." },
        allowed_origins: {
          type: "array",
          items: { type: "string" },
          description: "Exact HTTPS origins this credential may be autofilled into (e.g. ['https://www.penana.com']).",
        },
        ttl_seconds: { type: "number", description: "Intake link lifetime in seconds (60..3600, default 900)." },
      },
      required: ["name", "label", "allowed_origins"],
    },
  },
  {
    name: "browser_wait_for_secret_input",
    description: "Poll a pending secret intake created by browser_request_secret_input until the user saves it or it expires/times out. Returns metadata only — never plaintext.",
    inputSchema: {
      type: "object",
      properties: {
        intake_id: { type: "string" },
        timeout_s: { type: "number", description: "Max seconds to wait (default 300, max 1800)." },
      },
      required: ["intake_id"],
    },
  },
  {
    name: "browser_fill_secret",
    description: "Fill a stored Secure Store credential directly into the active tab's inputs server-side via CDP Input.insertText. The agent never sees plaintext credentials. Enforces allowed_origins and requires type='password' for password_selector unless allow_non_password_input=true.",
    inputSchema: {
      type: "object",
      properties: {
        name: { type: "string", description: "Credential name from browser_list_secrets / browser_request_secret_input." },
        username_selector: { type: "string", description: "CSS selector for username/email input." },
        password_selector: { type: "string", description: "CSS selector for password input (type='password')." },
        submit_selector: { type: "string", description: "Optional CSS selector to click after filling." },
        press_enter: { type: "boolean", description: "Press Enter after filling (ignored if submit_selector is provided)." },
        allow_non_password_input: { type: "boolean", description: "Allow password_selector on a non-password input (default false)." },
      },
      required: ["name"],
    },
  },
];

// --------------------------------------------------------------------------- //
//  Tool dispatcher                                                            //
// --------------------------------------------------------------------------- //
async function pollCondition(cond, deadline, intervalMs) {
  while (Date.now() < deadline) {
    try {
      if (cond.url_matches && new RegExp(cond.url_matches).test(page.url())) return true;
      if (cond.selector_present && (await page.$(cond.selector_present))) return true;
      if (cond.selector_disappears && !(await page.$(cond.selector_disappears))) return true;
      if (cond.text_appears) {
        const has = await page.evaluate((t) => document.body && document.body.innerText.includes(t), cond.text_appears);
        if (has) return true;
      }
    } catch {
      /* page navigated mid-poll; try again */
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  return false;
}

async function handleTool(name, args) {
  switch (name) {
    // --- navigation + observation -----------------------------------------
    case "browser_navigate": {
      await ensureBrowser();
      await page.goto(args.url, {
        waitUntil: args.wait_until || "domcontentloaded",
        timeout: args.timeout_ms || 60000,
      });
      return { url: page.url(), title: await page.title() };
    }
    case "browser_snapshot": {
      await ensureBrowser();
      let acc = null;
      // Try Playwright's accessibility.snapshot first (older API).
      try {
        if (page.accessibility?.snapshot) {
          acc = await page.accessibility.snapshot({ interestingOnly: true });
        }
      } catch { /* fall through */ }
      // Fallback: lightweight ARIA-aware DOM walk via page.evaluate.
      if (!acc) {
        acc = await page.evaluate(() => {
          const MAX_DEPTH = 30;
          const MAX_TEXT = 200;
          function walk(node, depth = 0) {
            if (!node || depth > MAX_DEPTH) return null;
            if (node.nodeType === Node.TEXT_NODE) {
              const t = (node.textContent || "").trim();
              return t ? { role: "text", text: t.slice(0, MAX_TEXT) } : null;
            }
            if (node.nodeType !== Node.ELEMENT_NODE) return null;
            const el = node;
            const tag = el.tagName.toLowerCase();
            const role = el.getAttribute("role") || tag;
            const item = { role };
            const label = el.getAttribute("aria-label") || el.getAttribute("alt") || el.getAttribute("title");
            if (label) item.label = label;
            if (el.id) item.id = el.id;
            if (tag === "input" || tag === "textarea" || tag === "select") {
              if (el.name) item.name = el.name;
              if (el.type) item.input_type = el.type;
              if (el.placeholder) item.placeholder = el.placeholder;
              if (el.value) item.value = String(el.value).slice(0, MAX_TEXT);
            }
            if (tag === "a" && el.href) item.href = el.href;
            if (["button", "a", "label", "h1", "h2", "h3", "h4"].includes(tag)) {
              const t = (el.innerText || "").trim();
              if (t) item.text = t.slice(0, MAX_TEXT);
            }
            const kids = [];
            for (const c of el.childNodes) {
              const r = walk(c, depth + 1);
              if (r) kids.push(r);
            }
            if (kids.length) item.children = kids;
            return item;
          }
          return walk(document.body);
        });
      }
      return {
        url: page.url(),
        title: await page.title(),
        accessibility: acc,
      };
    }
    case "browser_take_screenshot": {
      await ensureBrowser();
      const buf = await page.screenshot({ type: "png", fullPage: !!args.full_page });
      return { format: "png", base64: buf.toString("base64") };
    }
    case "browser_get_url": {
      await ensureBrowser();
      return { url: page.url() };
    }
    case "browser_get_title": {
      await ensureBrowser();
      return { title: await page.title() };
    }

    // --- interaction ------------------------------------------------------
    case "browser_click": {
      await ensureBrowser();
      await page.click(args.selector, { timeout: args.timeout_ms || 30000 });
      return { ok: true };
    }
    case "browser_type": {
      await ensureBrowser();
      await page.fill(args.selector, args.text);
      if (args.submit) await page.press(args.selector, "Enter");
      return { ok: true };
    }
    case "browser_press_key": {
      await ensureBrowser();
      await page.keyboard.press(args.key);
      return { ok: true };
    }
    case "browser_evaluate": {
      await ensureBrowser();
      const v = await page.evaluate(args.expression);
      return { result: v };
    }
    case "browser_wait_for": {
      await ensureBrowser();
      const t = args.timeout_ms || 30000;
      if (args.time_ms != null) { await page.waitForTimeout(args.time_ms); return { ok: true }; }
      if (args.selector) { await page.waitForSelector(args.selector, { timeout: t }); return { ok: true }; }
      if (args.url) { await page.waitForURL(new RegExp(args.url), { timeout: t }); return { ok: true, url: page.url() }; }
      if (args.text) {
        await page.waitForFunction(
          (txt) => document.body && document.body.innerText.includes(txt),
          args.text,
          { timeout: t }
        );
        return { ok: true };
      }
      throw new Error("browser_wait_for: provide one of selector | url | text | time_ms");
    }

    // --- tabs -------------------------------------------------------------
    case "browser_list_tabs": {
      await ensureBrowser();
      const tabs = await Promise.all(
        context.pages().map(async (p, i) => ({
          index: i,
          url: p.url(),
          title: await p.title().catch(() => ""),
          active: p === page,
        }))
      );
      return { tabs };
    }
    case "browser_new_tab": {
      await ensureBrowser();
      page = await context.newPage();
      if (args.url) await page.goto(args.url, { waitUntil: "domcontentloaded" });
      return { index: context.pages().indexOf(page), url: page.url() };
    }
    case "browser_switch_tab": {
      await ensureBrowser();
      const pages = context.pages();
      if (args.index < 0 || args.index >= pages.length) throw new Error(`tab index out of range (0..${pages.length - 1})`);
      page = pages[args.index];
      await page.bringToFront();
      return { active_index: args.index, url: page.url() };
    }
    case "browser_close_tab": {
      await ensureBrowser();
      const pages = context.pages();
      const idx = args.index ?? pages.indexOf(page);
      await pages[idx].close();
      page = context.pages()[0] || null;
      return { ok: true, remaining: context.pages().length };
    }

    // --- session / lease --------------------------------------------------
    case "browser_get_view_url": {
      await ensureBrowser();
      return { view_url: lease.view_url, lease_id: lease.lease_id, pod: lease.pod };
    }
    case "browser_hold": {
      await ensureBrowser();
      const minutes = args?.minutes === undefined ? 30 : Number(args.minutes);
      if (!Number.isFinite(minutes) || minutes < 0) {
        throw new Error("minutes must be a non-negative number");
      }
      holdUntilMs = minutes > 0 ? Date.now() + minutes * 60_000 : 0;
      const ext = minutes > 0 ? await allocatorExtend(lease.lease_id) : null;
      log(minutes > 0 ? `hold set for ${minutes}min` : "hold cleared");
      return {
        holding: minutes > 0,
        hold_seconds: minutes > 0 ? Math.round(minutes * 60) : 0,
        lease_expires_at: ext?.expires_at ?? lease.expires_at,
        max_session_seconds: ext?.max_session_seconds ?? null,
        note: minutes > 0
          ? "Idle auto-release paused and the allocator lease is being kept renewed. Call browser_hold({minutes: 0}) when the human is done."
          : "Hold cleared — normal idle timing resumed.",
      };
    }
    case "browser_get_session_info": {
      if (!lease) return { active: false };
      return {
        active: true,
        lease_id: lease.lease_id,
        pod: lease.pod,
        view_url: lease.view_url,
        cdp_url: lease.cdp_url,
        expires_at: lease.expires_at,
        current_url: page ? page.url() : null,
        idle_seconds: Math.round((Date.now() - lastActivityMs) / 1000),
        idle_release_seconds: Math.round(IDLE_RELEASE_MS / 1000),
        help_mode: isHelpModeActive(),
        active_help_ids: Object.keys(helpFlags),
        holding: isHoldActive(),
        hold_seconds_remaining: isHoldActive() ? Math.round((holdUntilMs - Date.now()) / 1000) : 0,
        passkey_authenticator: vauth ? { id: vauth.id, name: vauth.name } : null,
        // >0 means a human has the noVNC viewer open right now; -1 = unknown.
        viewers: lease ? await allocatorViewers(lease.lease_id) : 0,
      };
    }

    // --- human-offload ----------------------------------------------------
    case "browser_request_user_help": {
      await ensureBrowser();
      const help_id = `h-${Math.random().toString(36).slice(2, 10)}`;
      helpFlags[help_id] = {
        reason: args.reason,
        started_at: Date.now(),
        condition: args.wait_for || null,
      };
      log(`user help requested (${help_id}): ${args.reason}`);
      return {
        help_id,
        view_url: lease.view_url,
        reason: args.reason,
        instructions:
          `Share this URL with the user: ${lease.view_url}\n` +
          `Then call browser_wait_for_user_done({help_id: "${help_id}", condition: {...}}) to block until the user is done. ` +
          `The idle reaper is paused and the lease is kept alive until then.`,
      };
    }
    case "browser_wait_for_user_done": {
      await ensureBrowser();
      const help = helpFlags[args.help_id];
      if (!help) throw new Error(`unknown help_id: ${args.help_id} (already resolved?)`);
      const cond = args.condition || help.condition || {};
      if (!Object.keys(cond).length) throw new Error("provide a condition (url_matches | selector_present | selector_disappears | text_appears)");
      const deadlineMs = Date.now() + (args.deadline_seconds || 600) * 1000;
      const interval = args.poll_interval_ms || 2000;
      const satisfied = await pollCondition(cond, deadlineMs, interval);
      delete helpFlags[args.help_id];
      if (!isHelpModeActive()) holdUntilMs = 0;
      lastActivityMs = Date.now();
      const outcome = satisfied ? "satisfied" : "timeout";
      log(`user help (${args.help_id}) -> ${outcome}`);
      return {
        outcome,
        final_url: page ? page.url() : null,
        title: page ? await page.title() : null,
        elapsed_ms: Date.now() - help.started_at,
      };
    }

    case "browser_release": {
      const released = await teardown("explicit", {
        save_as: args?.save_as,
        save_domain_filter: args?.save_domain_filter,
        force: args?.force === true,
        waitForViewers: true,
      });
      if (released?.refused) {
        return {
          ok: false,
          released: false,
          lease_id: released.lease_id,
          view_url: released.view_url,
          ...released.refused,
        };
      }
      return {
        ok: true,
        released_lease_id: released?.lease_id,
        saved_to: released?.release_result?.saved_to || null,
        saved_format: released?.release_result?.saved_format || null,
      };
    }

    case "browser_load_profile": {
      if (!args?.name) throw new Error("name required");
      if (lease) {
        log(`browser_load_profile: tearing down existing lease to switch profile`);
        const r = await teardown("switch-profile", { waitForViewers: true });
        if (r?.refused) {
          throw new Error(
            `cannot switch profile: ${r.refused.error} — ${r.refused.hint}. ` +
            `Release explicitly with force:true if you really mean to discard that session.`
          );
        }
      }
      pendingProfile = args.name;
      await ensureBrowser();
      return {
        loaded: true,
        profile: args.name,
        pod: lease.pod,
        lease_id: lease.lease_id,
        view_url: lease.view_url,
        profile_injected: lease.profile_injected || null,
      };
    }

    case "browser_list_profiles": {
      return await allocatorProfilesGet();
    }

    case "browser_delete_profile": {
      if (!args?.name) throw new Error("name required");
      return await allocatorProfileDelete(args.name);
    }

    case "browser_list_trash": {
      return await allocatorTrash();
    }

    case "browser_recover_profile": {
      if (!args?.id) throw new Error("id required (from browser_list_trash)");
      if (!args?.name) throw new Error("name required (what to save it as)");
      return await allocatorTrash(`/${encodeURIComponent(args.id)}/restore`, {
        method: "POST",
        body: JSON.stringify({ name: args.name }),
      });
    }

    case "browser_passkey_attach": {
      await ensureBrowser();
      const v = await attachVirtualAuthenticator();
      let injected = 0;
      let rpIds = [];
      if (args?.name) {
        const saved = await allocatorPasskeys(`/${encodeURIComponent(args.name)}`);
        for (const c of saved.credentials || []) {
          // getCredentials returns extra read-only fields; addCredential rejects
          // unknown keys, so send back exactly the accepted shape.
          await v.cdp.send("WebAuthn.addCredential", {
            authenticatorId: v.id,
            credential: {
              credentialId: c.credentialId,
              isResidentCredential: !!c.isResidentCredential,
              rpId: c.rpId,
              privateKey: c.privateKey,
              ...(c.userHandle ? { userHandle: c.userHandle } : {}),
              signCount: c.signCount || 0,
            },
          });
          injected++;
          if (c.rpId && !rpIds.includes(c.rpId)) rpIds.push(c.rpId);
        }
        vauth.name = args.name;
      }
      return {
        attached: true,
        authenticator_id: v.id,
        name: args?.name || null,
        injected,
        rp_ids: rpIds,
        note: "Applies to the CURRENT tab only. Attach before the page runs navigator.credentials.*.",
      };
    }

    case "browser_passkey_save": {
      if (!args?.name) throw new Error("name required");
      if (!vauth) throw new Error("no virtual authenticator attached — call browser_passkey_attach first");
      const { credentials } = await vauth.cdp.send("WebAuthn.getCredentials", { authenticatorId: vauth.id });
      if (!credentials?.length) {
        throw new Error("authenticator holds no credentials — enrol a passkey on the site first");
      }
      const saved = await allocatorPasskeys(`/${encodeURIComponent(args.name)}`, {
        method: "PUT",
        body: JSON.stringify({ credentials }),
      });
      vauth.name = args.name;
      return saved;
    }

    case "browser_passkey_list": {
      return await allocatorPasskeys();
    }

    case "browser_passkey_delete": {
      if (!args?.name) throw new Error("name required");
      return await allocatorPasskeys(`/${encodeURIComponent(args.name)}`, { method: "DELETE" });
    }

    case "browser_list_secrets": {
      return await allocatorVault("/secrets");
    }

    case "browser_request_secret_input": {
      const body = {
        name: args.name,
        label: args.label,
        allowed_origins: args.allowed_origins,
        ...(args.ttl_seconds != null ? { ttl_seconds: args.ttl_seconds } : {}),
      };
      const created = await allocatorVault("/intakes", {
        method: "POST",
        body: JSON.stringify(body),
      });
      if (lease) {
        const waitMs = ((args.ttl_seconds || 900) + 60) * 1000;
        holdUntilMs = Math.max(holdUntilMs, Date.now() + waitMs);
      }
      return {
        ...created,
        next_step: "Send intake_url to the user (zero-OTP on allowlisted Tailscale personal devices, or Cloudflare Access SSO fallback), then call browser_wait_for_secret_input.",
      };
    }

    case "browser_wait_for_secret_input": {
      if (!args?.intake_id) throw new Error("intake_id required");
      const maxS = Math.min(Math.max(Number(args.timeout_s ?? 300), 1), 1800);
      const deadline = Date.now() + maxS * 1000;
      while (Date.now() < deadline) {
        const st = await allocatorVault(`/intakes/${encodeURIComponent(args.intake_id)}`);
        if (st.status !== "pending") {
          return {
            outcome: st.status,
            intake_id: st.intake_id,
            name: st.name,
            allowed_origins: st.allowed_origins,
            has_username: st.has_username,
            has_password: st.has_password,
            saved_at: st.saved_at,
          };
        }
        await new Promise((r) => setTimeout(r, Math.min(2000, Math.max(100, deadline - Date.now()))));
      }
      return { outcome: "timeout", intake_id: args.intake_id };
    }

    case "browser_fill_secret": {
      await ensureBrowser();
      const body = {
        lease_id: lease.lease_id,
        name: args.name,
        tab_url: page.url(),
        ...(args.username_selector ? { username_selector: args.username_selector } : {}),
        ...(args.password_selector ? { password_selector: args.password_selector } : {}),
        ...(args.submit_selector ? { submit_selector: args.submit_selector } : {}),
        press_enter: !!args.press_enter,
        allow_non_password_input: !!args.allow_non_password_input,
      };
      return await allocatorVault("/fill", {
        method: "POST",
        body: JSON.stringify(body),
      });
    }

    default:
      throw new Error(`unknown tool: ${name}`);
  }
}

// --------------------------------------------------------------------------- //
//  MCP server wiring                                                          //
// --------------------------------------------------------------------------- //
const server = new Server(
  { name: "browser-pool", version: "0.1.0" },
  { capabilities: { tools: {} } }
);

server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: TOOLS }));

server.setRequestHandler(CallToolRequestSchema, async (req) => {
  const { name, arguments: args } = req.params;
  try {
    const result = await handleTool(name, args || {});
    return {
      content: [
        {
          type: "text",
          text:
            typeof result === "string"
              ? result
              : JSON.stringify(result, null, 2),
        },
      ],
    };
  } catch (e) {
    log(`tool ${name} error: ${e.message}`);
    return {
      content: [{ type: "text", text: `ERROR: ${e.message}` }],
      isError: true,
    };
  }
});

const transport = new StdioServerTransport();
await server.connect(transport);
log(
  `MCP ready  tier=${TIER || "allocator-default"}  idle_release=${IDLE_RELEASE_MS / 1000}s  allocator=${ALLOCATOR}`
);
