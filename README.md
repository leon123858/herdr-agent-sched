# agentsched

agentsched 在 OpenCode、Pi 與單一 OpenAI-compatible Gateway 之間安排 Chat Completions 的送出時機。Gateway 繼續負責模型路由、雲地選擇及 provider 認證。

```mermaid
flowchart LR
    H[herdr panes] --> A[OpenCode / Pi]
    A -->|帶身分的 Chat Completions| S[agentsched]
    A -->|Run 事件與 heartbeat| S
    M[管理 CLI / 觸發端] -->|priority、策略、waits_for| S
    S --> P[策略與服務權]
    P --> C[HTTP 併發名額]
    C --> G[現有 AI Gateway]
    S -.選用的分類請求.-> Q[分類 Gateway]
```

## 快速啟動

需要 Go 1.22 或更新版本。Gateway 位址應包含 API 路徑，例如 `/v1`。

```sh
go build -o agentsched .
# 視需要編輯 setting.toml 的 [upstream].base_url
./agentsched serve --listen 127.0.0.1:8787 --concurrency 2
```

將任一 OpenAI-compatible client 的 API base URL 設為
`http://127.0.0.1:8787/v1`，即可透過預設的 `rr` 策略使用全域併發限制。
OpenCode 與 Pi 也可只設定 provider，不載入 adapter。所有無標記請求共用一組，
組內依入隊順序派送，因此只有無標記流量時，派送順序與 FIFO 相同。

升級後若要保留跨工具呼叫的服務權，請使用 `serve --policy run_to_idle`，
並繼續載入對應的宿主 adapter。

在另一個終端執行以下命令。Go module 也可直接以 `go run .` 執行。

```sh
./agentsched status
./agentsched agent set reviewer --priority 80
./agentsched policy list
./agentsched policy use run_to_idle
./agentsched policy set lease 2m
go test -v -run '^TestRunToIdleDemo$' .
```

示範使用本機假 Gateway，會印出 A1 結束、A 保留服務權、A2 抵達、A 結束以及 B 放行。

### Gateway 設定

`serve` 預設讀取目前目錄的 [setting.toml](setting.toml)。

```toml
[upstream]
base_url = "http://127.0.0.1:8000/v1"
```

位址留空、純空白或省略時使用 `http://127.0.0.1:8000/v1`。Gateway 所需的 Authorization 由 client 提供，agentsched 原樣轉發。用 `agentsched serve --config 路徑` 指定其他檔案，或用 `--config=` 略過。預設檔案可省略，明確指定的檔案必須存在。`--upstream` 可覆寫推論位址。修改後需重啟 scheduler。

## 身分與生命週期

| 身分 | 描述 |
| --- | --- |
| Agent | `reviewer@UUID` 代表一個角色實例。priority 依第一個 `@` 之前的角色名稱設定。adapter 每次初始化產生 UUID。 |
| Session | 宿主原生對話 ID。可先後處理多個 Run。 |
| Run | 一次宿主執行或觸發端交辦，可橫跨多次模型請求、工具、重試與等待。 |
| Request | scheduler 為每個接納的 HTTP 請求配置流水號，回應含 `X-Request-ID`。 |

帶身分的 Chat 請求須同時提供 `X-Agent-ID`、`X-Session-ID`、`X-Run-ID`。
`rr` 與 `fifo` 也接受三個標頭都省略的請求。這些請求只分配 Request ID，
不建立 Run，在狀態輸出中的 Agent、Session、Run 欄位為空。這些標頭與輸入的 `X-Request-ID` 在轉發前移除。原始 JSON bytes、model、工具欄位、回應狀態、錯誤和 SSE 會轉發。模型清單可透過 `GET /v1/models` 查詢，獨立於 chat 併發。

第一個 chat 請求可以先建立暫定 Run，晚到的 `start` 可補任務描述、parent、pane。重送 `start` 不會清空原資料。相同 Run ID 配上不同 Agent 或 Session 會收到 409。未知 Run 的 `end`、`fail`、`abort` 建立終止紀錄。程序存活期間，晚到的事件不能復活終止 Run，晚到的 chat 收到 409。Run 正常結束時已送出的 HTTP 可繼續完成，失敗與中止會取消在途請求。

## 排程與管理

- `rr`（預設）依完整 Agent ID 分組，無標記請求共用一組。每輪從下一個有待派送請求的組別放行一筆，組內遵循 FIFO。
- `run_to_idle` 在有可派送容量時，由待派送請求選出 owner。工具執行期間即使 upstream 空閒，owner 仍保留服務權。owner 明確等待子 Run 時，子 Run 及其遞迴依賴可取得名額，等待中的父 Run 暫停送出新請求。parent 只表示來源。
- `fifo` 依排隊序放行，有容量時可以同時派送多個 Run。相同 Run 的多個就緒請求可佔用多個名額。併發大於一時，網路與宿主工作執行緒可能影響 Gateway 觀察到的抵達順序。
- 在 `run_to_idle` 與 `classify` 中，priority 越大越先選，同分使用請求入隊順序。Run 值優先於角色預設。更新即重新評估，`run_to_idle` 的既有 owner 保持其服務權。切換策略時清除既有 owner，已在途請求繼續佔用名額。
- `run_to_idle` 與 `classify` 要求完整身分。無標記請求會收到 HTTP 409，可切回 `rr` 或 `fifo`。已有無標記請求排隊時，切換到這兩個進階策略會收到 409，待請求派送後即可重試。
- wait 是集合，重複加入與解除可重送。加入時雙方必須已是 active，循環遭拒。子 Run 結束、中止、失敗或失聯會解除所有指向它的 wait，結果與失敗通知由觸發端處理。

```sh
./agentsched run set RUN_ID --priority 100
./agentsched run set RUN_ID --clear
./agentsched explain RUN_ID
./agentsched run wait PARENT_RUN CHILD_RUN
./agentsched run unwait PARENT_RUN CHILD_RUN
./agentsched event start worker@instance native-session CHILD_RUN --parent PARENT_RUN --task '執行測試'
./agentsched event abort worker@instance native-session CHILD_RUN
```

管理 CLI 使用 `SCHED_URL`，預設為 `http://127.0.0.1:8787`，成功時輸出 JSON。相同操作可直接使用 `GET /admin/status`、`GET /admin/explain/{run}`、`GET /admin/policies` 及 `POST /admin/events`。例如：

```sh
curl -fsS http://127.0.0.1:8787/admin/events \
  -H 'Content-Type: application/json' \
  -d '{"action":"wait","run":"PARENT_RUN","target":"CHILD_RUN"}'
```

`priority` 事件以 `priority:null` 清除覆寫。`agent`、`policy`、`lease` 事件分別設定角色 priority、使用的策略與 lease 時間。狀態與 explain 顯示 owner、依賴、有效 priority、佇列、在途與近期派送原因。任務描述、完整 prompts 和認證資訊留在管理輸出之外。

## OpenCode v2

使用 [範例設定](examples/opencode.json)。將 `demo` 改為 Gateway 支援的 model ID，並保留範例中 Chat Completions provider 套件。plugin 路徑是相對於設定檔，若移動設定檔，同步改為 [adapter 目錄](adapters/opencode) 的絕對路徑。建議用專案設定或暫存工作目錄。

```sh
export AGENTSCHED_LOCAL_KEY=local
export SCHED_AGENT_NAME=reviewer
export SCHED_URL=http://127.0.0.1:8787
# 在放有已調整 opencode.json 的專案或暫存目錄啟動
OPENCODE_CONFIG="$PWD/opencode.json" opencode --standalone
```

| 宿主訊號 | scheduler 行為 |
| --- | --- |
| `session.hook("prompt")` | 收集明確任務描述。 |
| `session.hook("model.request")` | 為 agentsched provider 的首個模型請求建立 Run，後續請求沿用標籤。 |
| `session.execution.succeeded` | 結束。 |
| `session.execution.failed` | 失敗。 |
| `session.execution.interrupted` | 中止。 |

OpenCode 2.0.27 使用 execution 事件辨識結束。工具與宿主重試期間保留 Run。若同一 Session 在 execution 外部另發 title 或手動壓縮，且該流量也設定走 agentsched，請使用獨立模型設定避開這個組合，或以顯式事件結束該輔助 Run。跨 Agent 的等待由觸發端宣告。介面參考 [OpenCode server plugin](https://opencode.ai/docs/build/plugins/server/) 和 [provider 設定](https://opencode.ai/docs/providers/)。

## Pi

使用支援 `before_provider_headers` 和 `agent_settled` 的 Pi 版本，從此專案載入 extension：

```sh
export SCHED_AGENT_NAME=worker
export SCHED_URL=http://127.0.0.1:8787
export SCHED_MODEL=demo
pi -e "$PWD/adapters/pi/agentsched.ts" --model "agentsched/$SCHED_MODEL"
```

extension 註冊 `openai-completions` provider。設定 `SCHED_CONTEXT_WINDOW` 與 `SCHED_MAX_TOKENS` 以匹配實際模型能力。首個 `before_agent_start` 收集 prompt，provider headers hook 為指定 provider 注入身分。Pi 的 `agent_end` 可能出現在重試、壓縮或排隊訊息之間，extension 等到 `agent_settled` 才回報結束或中止。session shutdown 中止尚未結束的 Run。跨 Agent 等待一樣透過 CLI 或 API。參考 [Pi extension 文件](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/extensions.md) 和 [自訂 provider](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/custom-provider.md)。

## Herdr 排程 plugin

```sh
go build -o ./agentsched .
herdr plugin link "$PWD"
herdr plugin pane open --plugin agent.schedule --entrypoint scheduler
```

在 agent pane 設定 `SCHED_HERDR_CALLBACKS=1` 與 `SCHED_URL=http://127.0.0.1:8787`，並將宿主 provider 指向同一位址的 `/v1`。Adapter 使用 `HERDR_PANE_ID` 與 `HERDR_SOCKET_PATH` 建立關聯。若啟動方式未注入 socket 路徑，將該 Herdr session 的 socket 路徑傳入 pane 環境。

用 `herdr plugin config-dir agent.schedule` 找到設定目錄，在其中放置 `setting.toml`。使用 `[upstream]` 設定 Gateway。若同時啟動多個 Herdr session，各自配置一個位址。

```toml
[herdr]
listen = "127.0.0.1:8787"
```

`idle` 與 `done` 結束對應 Run。pane 退出或關閉且 agent 已消失時中止 Run。通知缺失或無法確認歸屬時，Run 依既有 lease 回收。用 `herdr plugin log list --plugin agent.schedule` 查看 callback 執行結果。

長駐 skill 若持續被 Herdr 標為 `working`，`run_to_idle` 會保留模型派送權。若要讓其他 Run 在 CLI 或桌面工具等待期間使用模型，可切換至 `fifo`。應用層自行決定領單、工具執行及結果回報方式。

用 `python3 scripts/smoke-herdr-plugin.py` 在隔離 session 驗證 callback，並量測從回報完成到觀察到 END 的時間。

## herdr 直連

以下以 herdr 0.9.3 為例。先在 herdr 開啟一個 shell pane，將 `WORKDIR` 指向已放置 OpenCode 設定的目錄。執行 split 後，從輸出複製新 pane ID 到 `PANE`。啟動參數會交給宿主。

```sh
herdr pane split --current --direction right --cwd "$WORKDIR" \
  --env SCHED_AGENT_NAME=reviewer --env AGENTSCHED_LOCAL_KEY=local \
  --env "OPENCODE_CONFIG=$WORKDIR/opencode.json"
herdr pane list
# 將清單中的新 pane ID 設為 PANE
herdr agent start reviewer --kind opencode --pane "$PANE" -- --standalone "$WORKDIR"
herdr agent prompt reviewer '請列出這個專案的主要入口'
./agentsched status
```

`reviewer` 是 herdr 註冊名稱，也是傳給 adapter 的角色名稱。status 中的 `agent` 是 `reviewer@UUID`，Run 的 `pane` 會讀取 herdr 注入的 `HERDR_PANE_ID`，可用 `SCHED_PANE_ID` 顯式覆寫。手動啟動時在該 pane 設定相同環境變數即可。Pi 可在另一 pane 使用 `herdr agent start worker --kind pi --pane "$PANE" -- -e /absolute/path/adapters/pi/agentsched.ts --model agentsched/demo`，並先設定 `SCHED_MODEL=demo` 與 `SCHED_AGENT_NAME=worker`。herdr 的狀態可用於觀測，`agent prompt --wait` 等的是 pane 狀態，Run 的生命週期由 adapter 回報。

## 分類策略與 timeout

```sh
./agentsched serve --classifier-url http://127.0.0.1:8000/v1 --classifier-model small-model
# 在另一終端啟用
./agentsched policy use classify
./agentsched policy set classification-timeout 5s
./agentsched policy set classification-concurrency 2
```

分類直接呼叫指定 Gateway，使用可匿名呼叫的分類端點，預設每次最多 5 秒、最多兩個在途分類，依任務描述與完整 chat bytes 的雜湊重用結果。分類輸入最多取末段 16,000 bytes，失敗回退 `normal`。策略將已分類的 urgent 請求排在 normal 前，同類依 priority 與入隊順序。啟用時，任務與模型請求內容也會送往分類 Gateway。Go 策略可在 `policies` 註冊，實作 `Policy.Decide(Snapshot) Decision` 後重新編譯。

- `--queue` 預設 128，滿時回 429。`--queue-timeout` 預設 5 分鐘，只計到接納。
- `--inference-timeout` 預設 10 分鐘，含串流。`--lease` 預設 2 分鐘。adapter 每 15 秒發 heartbeat，工具執行期間照常更新。使用顯式觸發器時也可自行發 heartbeat，或設定 `--lease 0` 並自行負責關閉 Run。
- 客戶端本身的逾時或重試可能早於 scheduler 的 queue timeout。依宿主及 Gateway 調整排隊上限、停等時間與宿主 timeout。scheduler 不重送推論。斷線從佇列移除，在途取消傳到 Gateway。
- 預設 loopback，管理 API 供本機信任的程序使用，由程序記憶體保存。重啟會使等待或在途連線失敗，並清除 owner、優先權及事件歷史。仍在執行的 adapter 會以後續 heartbeat 或 chat 重新登記原本的活躍 Run。需要新的交辦時由宿主重新開始。終止紀錄會保留到程序重啟，長時間運行需留意記憶體。

## 參考與驗證

參考 tinyllb commit `3feaa7b17e495524d74f318637758fb4adf5169b` 的 `README.md`、`config.example.yaml`、`src/flow/identify.rs`、`src/scheduler/mod.rs`、`src/gateway/proxy.rs`、`tests/lifecycle_cancel.rs`。採用 flow 身分與接納分離、有界佇列和串流生命週期釋放容量的概念。agentsched 用宿主 Run 事件保留跨工具的服務權，並加入明確依賴、單 Gateway 轉發、管理 CLI 和可選內容分類。[tinyllb 原始碼](https://github.com/gtrak/tinyllb/tree/3feaa7b17e495524d74f318637758fb4adf5169b)

```sh
go build ./...
go test ./...
go vet ./...
go test -race ./...
node --experimental-strip-types --test adapters/*.test.mjs
python3 scripts/smoke-host.py
python3 scripts/smoke-host.py --herdr
python3 scripts/smoke-host.py --pi "$(command -v pi)"
```

Go 測試使用本機 HTTP 假 upstream，Node 測試使用 mock 事件傳輸。OpenCode 煙霧測試使用臨時 XDG 與本機假 Gateway。已在 OpenCode 2.0.27 驗證假 Gateway 收到實際 Chat Completions，以及終止事件釋放服務權。herdr 0.9.3 的隔離 pane 實測以 `agent start` 與 `agent prompt` 完成，scheduler 上的角色實例、原生 Session 和 pane ID 均對應。原本 PATH 沒有 Pi，另用暫存安裝的 Pi 1.7.0 完成真實 extension 煙霧測試。三種煙霧測試皆使用假 Gateway。

## 整批完成時間對照

`go run ./cmd/uxbench --require-clean --out uxbench.json` 會建置目前專案，在臨時目錄啟動 scheduler，以假 Gateway 跑 `fifo`、`run_to_idle`、直連三種模式。需要可開啟本機 loopback TCP port，無需網路、真實模型或 API 金鑰。快速檢查可加 `--pairs 1`。完整實驗預設每個組合暖機後跑 30 組配對，輪替模式先後。

| 案例 | 內容 |
| --- | --- |
| `overlap` | 三個 Run 交錯進行多輪推論和工具呼叫 |
| `dependency` | A 明確等待 C，B 和 D 競爭推論名額 |
| `long_tool` | A 長時間跑工具，三個背景 Run 先後提交 |

每種案例用相同提交規則與 Gateway 併發上限（1 或 2）。以批次起始到最後 Run 成功為整批時間。JSON 含每個 Run 的首字等待與完成時間、Gateway HTTP 抵達與服務起迄、空閒時間、失敗及遺漏／重複派送。每個案例和併發組合等權，採配對改善率中位數。判定門檻為相對 FIFO 整批改善至少 10%、無工作負載失敗或重複派送，而且個別組合首字 p95 的增幅不超過 25% 或 250 ms 兩者中較大的值。直連用於量化加上排程的整體差異。`--require-clean` 讓程序在工作負載失敗時回傳非零，UX 判定則由 JSON 的 `Passed` 欄位與終端輸出呈現。

### Linux mock 實測

Linux amd64、Go 1.22.2 共跑了 540 次測量，無工作負載失敗或重複派送。等權配對後，`run_to_idle` 的整批時間中位數相對 FIFO 增加 **56.2%**，相對直連增加 **57.1%**，未達整批改善門檻。以下是各案例的整批時間中位數，單位為毫秒。

| 案例 | 併發上限 | FIFO | run_to_idle | 直連 |
| --- | ---: | ---: | ---: | ---: |
| overlap | 1 | 98.2 | 163.9 | 94.9 |
| overlap | 2 | 84.9 | 162.9 | 82.9 |
| dependency | 1 | 85.3 | 96.1 | 81.3 |
| dependency | 2 | 46.2 | 95.2 | 44.9 |
| long_tool | 1 | 129.9 | 173.8 | 128.5 |
| long_tool | 2 | 129.6 | 170.7 | 127.9 |

這批案例使用固定的模擬推論和工具耗時，結果支持以 FIFO 作為追求整批完成速度的候選策略。真實模型與宿主上的結果待實機對照。

### 原生 Windows x64

在 PowerShell 從專案根目錄執行。同一套 Go mock 測試會驗證串流首段以及排隊和在途取消，基準工具會在含空白與繁體中文的暫存路徑建置與啟動子程序。GitHub Actions 提供 Windows 和 Linux 的快速檢查。

```powershell
go build ./...
go test ./...
go vet ./...
go build -o agentsched.exe .
go run ./cmd/uxbench --require-clean --out uxbench.json
```

若已安裝宿主，使用 Python 3 分別驗證 OpenCode、Pi 與 herdr。煙霧測試會使用暫時的宿主設定和假 Gateway。把 `pi.cmd` 換成實際使用的 Pi 啟動檔。

```powershell
python scripts/smoke-host.py
python scripts/smoke-host.py --pi (Get-Command pi.cmd).Source
python scripts/smoke-host.py --herdr
```

在 herdr 手動驗證時，依上方 herdr 章節建立 pane 並送出相同的一批任務。PowerShell 用 `$env:SCHED_URL` 和 `$env:SCHED_AGENT_NAME` 傳遞設定，用 `.\agentsched.exe status` 核對 pane、Agent、Session 與 Run，再用 `.\agentsched.exe explain RUN_ID` 檢查等待原因和派送決策。

### Windows 上的 Ollama

先從 `ollama list` 選定支援工具呼叫的本機模型，從 `/v1/models` 確認相同標籤。先直連及透過 scheduler 各跑一次 Chat Completions，確認串流資料、工具呼叫及取消。工具檢查可要求模型呼叫只回傳固定值的測試工具，核對串流的 `delta.tool_calls` 並送回工具結果。取消時，在串流第一段到達後關閉 client，確認 scheduler 容量釋放，下一個請求可完成。將模型的暖機與冷啟動結果分開。

```powershell
$base = 'http://127.0.0.1:11434/v1'
$model = '填入 ollama list 的模型名稱'
Invoke-RestMethod "$base/models"
go run ./cmd/uxbench --upstream $base --model $model --ollama-version (ollama --version) --hardware '填入 CPU / GPU / RAM' --timeout 5m --out ollama-warm.json
go run ./cmd/uxbench --upstream $base --model $model --ollama-version (ollama --version) --hardware '填入 CPU / GPU / RAM' --thermal cold --timeout 5m --out ollama-cold.json
```

`--thermal cold` 只接受 loopback Ollama，會在每次試驗前透過 `/api/generate` 卸載所選模型。請用專供測試的 Ollama 實例執行。先用 `--pairs 1` 試跑可確認模型與串流格式，完整比較再用預設組數。暖機實驗會先執行未計入報告的同模型試驗。benchmark 可加上 `--config setting.toml` 讀取其中的 Gateway 位址。記錄 Ollama 設定與硬體，在固定環境內比較三種模式。測量中的工具耗時由測試器模擬，實際宿主工具流程另用 herdr 驗證。

[Ollama Windows 文件](https://docs.ollama.com/windows) · [OpenAI 相容 API](https://docs.ollama.com/api/openai-compatibility)

### 平均 Run 完成時間與 KV cache 敏感度

`--score mean-run` 用每個 Run 從提交到成功結束的耗時取算術平均，包含排隊、推論、工具和依賴等候。每個批次都有一個平均值，用它計算配對改善率。整批時間與首字等待仍一併輸出，改善門檻仍為 10%。

```sh
go run ./cmd/uxbench --score mean-run --require-clean --out ux-mean.json
go run ./cmd/uxbench --score mean-run --cache-entries 1 --require-clean --out ux-mean-lru1.json
go run ./cmd/uxbench --score mean-run --cache-entries 4 --require-clean --out ux-mean-lru4.json
```

mock 假設同一 Run 的模型請求有一份可復用的前綴，跨 Run 前綴互異。每批從空的共享 LRU 開始，Gateway 開始服務時查找前綴。未命中會增加 30 ms 的模擬 prefill，可用 `--cache-miss-penalty` 調整。請求命中率的分母包含首次請求。這個模型可比較跨 Run 交錯與快取容量的影響，真實 Gateway 可能使用不同的 token 粒度、路由、執行實例與淘汰方式。

實機驗證時，讓同一 Run 的各輪保留相同的長 prompt 前綴，再加入逐輪變動的尾段。固定模型、後端與併發設定，對照兩種策略的平均 Run 耗時、prefill 時間及快取 token 比率。Ollama 原生 Chat API 文件列出 `prompt_eval_cached_count`、`prompt_eval_count` 和 `prompt_eval_duration`。實驗應先確認安裝版本及 Gateway 暴露的欄位，再從後端取得計數。缺少 cached token 計數時，可比較 prefill，但快取命中率應留空。 [Ollama Chat API](https://docs.ollama.com/api/chat)

在 Linux 的單併發依賴案例中，停用快取時，FIFO 和 `run_to_idle` 的平均 Run 時間分別為 57.8 ms 和 56.5 ms，整批時間中位數則為 85.1 ms 和 96.7 ms。平均和整批指標在這裡選出不同策略。

單槽 LRU 的交錯案例中，併發為 1 時，FIFO 的命中率是 0%，平均 Run 時間是 264.2 ms。 `run_to_idle` 的命中率是 57.1%，平均 Run 時間是 181.1 ms，但首字等待 p95 從 117.9 ms 增加到 217.3 ms。將併發提高至 2 後，兩策略各自的命中率維持原值，FIFO 的平均 Run 時間回到領先。評估模型快取時應同時量測有效平行度、prefill 和首字等待。

三種快取設定共完成 1,620 次測量，無工作負載失敗。以六種工作負載與併發組合等權比較，`run_to_idle` 的配對平均 Run 耗時相較 FIFO 的變化中位數為：停用快取 +104.4%、單槽 +48.2%、四槽 +59.0%。四槽足以保留所有測試 Run 的前綴，三種模式在各案例的命中率一致。
