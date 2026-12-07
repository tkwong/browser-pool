# browser-pool tests

## 點 run

```bash
pip install httpx
make smoke
# 或
python3 tests/smoke.py
```

需要 `BROWSER_POOL_URL` env(allocator base URL)。Credentials 三條 path 任揀其一:

```bash
# 1. one-line BROWSER_TOKEN env (推 — 同 install-mcp.sh 一樣 shape):
BROWSER_POOL_URL=https://allocator.example.com \
BROWSER_TOKEN=<client_id>:<client_secret> \
make smoke

# 2. JSON file (default): ~/.config/browser-pool/service-token.json
BROWSER_POOL_URL=https://allocator.example.com make smoke

# 3. split env vars (legacy)
BROWSER_POOL_URL=... CF_ACCESS_CLIENT_ID=... CF_ACCESS_CLIENT_SECRET=... make smoke
```

成功收尾係 `FAIL: 0`,exit code 0。

## Smoke 涵蓋

| Step | 確認 |
|---|---|
| healthz | allocator 起咗;pool size ≥ 1 |
| profile CRUD | PUT / GET / LIST 三 verb 對 1 個 synthetic cookie 嘅 profile work |
| acquire {profile} | 200 + `cdp_url` + `view_url` + `profile_injected.cookies == 1` |
| **CDP reach from this client** | `{cdp_url}/json/version` 200 + Chrome version + `webSocketDebuggerUrl` scheme matches cdp_url scheme (`wss:` for `https:`, `ws:` for `http:`). 抓返 2026-05-31 嗰個 "operator-only Tailscale URL" mistake — agent network 唔通就即刻 fail |
| release {save_as, save_domain_filter} | `saved_to` 寫返;dumped profile 入面個 synthetic cookie name/value/HttpOnly/Secure 全部 preserved |
| per-token quota | 順序 acquire 到 cap;next acquire = `429` + `Retry-After` + `error=token_quota_exceeded`;已有 caller lease 會計入 quota |
| Default acquire | 冇 profile param 嗰陣 `profile_injected` 係 null |
| Cleanup | 兩個 synthetic profile DELETE 走 |

## 點 fail 嗰陣 debug

| 症狀 | 多數係 |
|---|---|
| `PUT 200 (502 …)` | allocator 容器仲未 rollout 完。等 30s 再試,或者 `kubectl -n browser-pool rollout status deploy/allocator` |
| `profile_injected.cookies == 1 (None)` | sidecar `/inject-profile` fail。`kubectl logs <pod> -c control` 睇 |
| `synthetic cookie survived inject→dump round-trip ([])` | 大機會 Chrome 嘅 cookie store 唔肯 accept 我哋嘅 cookie record(domain prefix、SameSite 衝突)。比較 PUT body 同 dumped 嘅 diff |
| `acquire #N == 423 (200)` | pool 比預期大。check `kubectl -n browser-pool get sts/chrome-vnc -o jsonpath="{.spec.replicas}"` 同 allocator env `POOL_PODS` 對齊冇 |
| `Missing CF_ACCESS_…` | service token file 唔見;`ls ~/.config/browser-pool/` 確認;或者 env override |

## Layer 0:unit(pure logic)

```bash
make unit
```

`tests/test_pod_overrides.py` —— 冇 allocator、冇 cluster、冇 network,import
`allocator/main.py` 再直接叫啲 helper。要 `uv`(system python3 冇 fastapi)。

專門守住 **per-pod env override** 嗰個 refactor(2026-09,為咗 ml110 呢類
off-cluster node)。重點唔係 ml110,而係六個 in-cluster pod 喺冇 override 之下
出嚟嘅 URL 要同舊 template **一模一樣** —— 個 refactor 掂過每一個 allocator→pod
call site,所以 regression 風險喺 pod 嗰邊,唔係新 node 嗰邊。

| Check | 確認 |
|---|---|
| in-cluster pod | `_control_url` / `_pod_internal_url` / `_pod_url` / `_cdp_url` 四個全部等於舊 template output |
| 冇 `VIEW_URL_*` | `_static_view_url` 係 `None` ⇒ 照 spawn per-lease Quick Tunnel |
| 冇 `CF_ACCESS_*_<POD>` | `_pod_headers` 係 `{}` ⇒ in-cluster 行 plaintext,唔會突然要 CF Access |
| 冇 `CDP_URL_<POD>` | 返 `None`,唔係空 string |
| ml110 | 六個 override 全部蓋過 template |
| tier | 普通 request 唔會 overflow 去 ml110；`real-gpu` 明確 opt-in 先派 ml110；未知 tier = 400；缺/錯 credential = 503；per-tier capacity 正確 |
| dash→underscore | pod `chrome-vnc-3` 讀到 env `CONTROL_URL_CHROME_VNC_3` |
| 空白 override | `CONTROL_URL_ML110=` 真正停用 control，唔會 fallback 去 in-cluster URL |

30 checks,<1s。

`tests/test_ephemeral_only.py` 另外用 synthetic CF Access JWT 同 temporary store
驗證 `EPHEMERAL_ONLY_IDENTITIES`：指定 identity 淨係可以 acquire/release，
所有 profile／passkeys／trash route、`save_as`、admin/audit metadata 同其他
lease 嘅 `/status` viewer link 都要 403；其他 identity 同 anonymous `/status`
行為不變，empty policy 亦唔會改變現有 caller。
50 checks,<1s。`make unit` 會連住兩個 test file 一齊跑。

## Layer 2:integration(Playwright)

```bash
make integration
# 等於 cd clients/mcp && node test-integration.mjs
```

`clients/mcp/test-integration.mjs` 用 Playwright 真正打開 browser + navigate,exercise smoke.py 唔 cover 嘅 path:CDP WebSocket upgrade through CF Tunnel、真實 page render、profile inject 入 context cookies。

| Step | Check |
|---|---|
| acquire + connect | `acquire 200`、`cdp_url` 係 CF Tunnel URL、`view_url` 係 trycloudflare、`connectOverCDP` 真接到 |
| navigate example.com | HTTP 200、title contains 'Example'、body innerText > 100 chars |
| navigate aastocks.com | HTTP 200、title 係 AAStocks 中文、body innerText > **1000 chars**(catches anti-bot challenge pages、agent 報 0 chars 嗰類 bug)|
| profile inject | acquire {profile} → `profile_injected.cookies > 0`、`context.cookies().length >= injected count` |

13 checks total。較 smoke 慢(~30-45s,因為兩次 navigate + Playwright connect),所以 opt-in 唔自動跑。

## 三層 test pyramid 分工

```
unit(pure logic,<1s)          ← 改完 allocator/main.py 即刻跑
smoke(httpx,~10s)             ← daily quick check,deploy verify
integration(Playwright,~40s)  ← agent report 「somehow 0 chars / blank」嗰陣跑
```

`make smoke` 全綠但 agent 仍有 issue → 跑 `make integration`,大機會抓到 client-path bug。

## 仲未 cover

- MCP integration(spawn `node clients/mcp/index.mjs`,stdio dispatch 22 tools)
- 並發 lease lifetime / reaper expiry timing
- Allocator unit tests 嘅其餘部分(profile name regex、auth header parsing)
- Human offload flow(help_mode → wait_for_user_done,要 human)
