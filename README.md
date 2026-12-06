# agentsched

讓 Herdr 裡的 agent 共用一個 OpenAI 相容的 Gateway，並集中排程模型推論。

- 以全域併發上限控制同時送往 Gateway 的 Chat Completions。預設策略 `rr` 讓有排隊請求的 agent 輪流取得名額。
- Adapter 回報 Run 的開始、心跳和結束。每個 Run 可涵蓋多輪推論與工具呼叫。
- 支援 FIFO、Run 服務權、優先權、依賴等待與選用的請求分類。可用 CLI 查看佇列、在途請求及派送原因。

目前支援的 agent

- OpenCode
- Pi Agent

## 基本設計

```mermaid
flowchart LR
    H[Herdr panes] --> A[Agent adapter]
    H --> B[Other Agent adapter]
    A -->|模型請求與 Run 事件| S[agentsched plugin]
    B -->|模型請求與 Run 事件| S
    S -->|排程與併發控制| G[OpenAI-compatible Gateway]
```

## Quick Start

準備 

- Go 1.22 以上
- Herdr 0.9.3 以上
- OpenCode 2 或 Pi 1.7
- 一個 OpenAI 相容 Gateway

以下命令從本 repo 根目錄執行。

### 1. 安裝 adapter

以下命令會建立專案設定檔。若已有同名檔案，請將範例設定合併進去。

**OpenCode**

```sh
(set -C; sed 's|../adapters/opencode|./adapters/opencode|' examples/opencode.json > opencode.json)
```

**Pi agent**

```sh
mkdir -p .pi
cp -n examples/pi-settings.json .pi/settings.json
```

首次執行 Pi 時，依提示信任本專案，Pi 就會載入 extension 和預設模型。

### 2. 啟動 Herdr、scheduler plugin 和 OpenCode

```sh
herdr
```

在 Herdr 內的 shell 回到本 repo 根目錄，連結 plugin 並找出設定目錄。

```sh
go build -o ./agentsched . && herdr plugin link "$PWD"
herdr plugin config-dir agent.schedule
```

在輸出的目錄建立 `setting.toml`，填入 Gateway 位址及實際模型 ID。兩種 adapter 會使用同一份設定。

```toml
[herdr]
concurrency = 2

[upstream]
base_url = "http://127.0.0.1:8000/v1"
model = "demo"
# api_key = "你的 Gateway Bearer token"
```

```sh
herdr plugin pane open --plugin agent.schedule --entrypoint scheduler --no-focus
opencode --standalone
```

### 3. 在多個 pane 平行推論

在另一個 Herdr pane 回到同一個專案目錄，再啟動一個 `opencode --standalone` 或直接執行 `pi`。在兩個 agent 輸入各自的任務。以上設定最多同時放行兩筆模型推論，超出名額的請求會排隊。

## 用法

在 repo 根目錄執行 `./agentsched status` 查看 Run、佇列和在途請求。用 `./agentsched explain RUN_ID` 查看派送原因，或用 `./agentsched policy list` 查看可切換的策略。

預設使用本機 scheduler `127.0.0.1:8787`，基本用法無需設定環境變數。更改 Gateway、模型或併發數時，編輯 Herdr plugin 的 `setting.toml`，再關閉並重新開啟 scheduler pane。
