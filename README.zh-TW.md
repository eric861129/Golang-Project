# Hookrelay

[![CI](https://github.com/eric861129/Golang-Project/actions/workflows/ci.yml/badge.svg)](https://github.com/eric861129/Golang-Project/actions/workflows/ci.yml)

用 Go 寫的 Webhook 投遞服務。事件收一次，簽章後送到每個訂閱端，至少送達一次，就算行程中途被砍掉也一樣。

[English](README.md) · [架構](docs/architecture.md) · [設計決策](docs/adr) · [API](api/openapi.yaml) · [AI 協作紀錄](docs/ai-collaboration.zh-TW.md) · [用 .NET 觀念讀這個專案](docs/dotnet-to-go.zh-TW.md)

## 為什麼有這個 repo

我是 C#／.NET 工程師，開始做這個專案時沒有 Go 經驗。這是一個公開的實驗：用不熟的語言，靠指揮 AI agent 能做到什麼程度？條件是結果必須拿得出證據，不能只是看起來不錯。

程式碼由 Claude Code 撰寫。[AI 協作紀錄](docs/ai-collaboration.zh-TW.md)寫了哪些決定是誰做的、AI 錯在哪裡、怎麼發現的，以及還有什麼沒驗證。

## 功能

- **事件不遺失。** 事件和投遞工作寫在同一筆交易，commit 之後才回 `202`。有一個測試會在運作中砍掉行程，再確認每個已接受的事件都送達。
- **安全的重試。** 指數退避加隨機抖動、遵守 `Retry-After`、有存活期限，放棄的投遞可以重送。
- **壞掉的端點不拖累別人。** 每個端點各有並行上限、速率上限和斷路器。
- **可以跑多個實例。** 用 `SKIP LOCKED` 加租約領工作，太晚回來的結果會被 fencing token 擋下。
- **訊息有簽章。** 遵循 [Standard Webhooks](https://www.standardwebhooks.com)，並附一個給接收端用的 Go 套件。
- **SSRF 防護。** 在連線當下檢查解析後的位址，DNS rebinding 繞不過去。
- **優雅關機。** 進行中的請求可以跑完，其餘退回佇列，不扣重試次數。
- **維運。** Prometheus 指標、健康檢查、結構化日誌，容器映像沒有 shell，也不用 root 執行。

## 試跑

需要 Docker。

```sh
docker compose up --build --wait
AUTH='Authorization: Bearer local-development-key'

# 讓示範接收端訂閱，再發一個事件
curl -s localhost:8080/v1/endpoints -H "$AUTH" -d '{"url":"http://receiver:8090"}'
curl -s localhost:8080/v1/events -H "$AUTH" -H 'Idempotency-Key: order-42' \
  -d '{"type":"invoice.paid","payload":{"invoice":42}}'

docker compose logs receiver
curl -s localhost:8080/v1/deliveries -H "$AUTH"
```

## 證據

每次 push 都會在 GitHub Actions 跑這些檢查。數字來自[這一次執行](https://github.com/eric861129/Golang-Project/actions/runs/52693396907)，每次執行的摘要頁也有當次的數字。

| 主張 | 證據 |
| --- | --- |
| 已接受的事件不怕當機 | 接受 151 個事件後砍掉行程，300 個事件最後全部送達，共送出 308 次請求。多出的 8 次重複，就是「至少一次」的意思 |
| 有負載時撐得住 | 20,000 筆投遞全數送達，沒有重複，簽章全部正確 |
| 能應付失敗 | 接收端故意拒絕 10% 的請求，8,000 筆投遞仍全數送達 |
| 沒有發現資料競態 | 所有測試都開競態檢查、隨機順序，並接真的 PostgreSQL |
| 測試涵蓋率 | `internal` 和 `webhook` 的敘述涵蓋 88% |
| 上面的試跑步驟可用 | CI 會實際執行 |

輕載時一次送一個事件，從發佈到送達：中位數 2.7 毫秒，p99 為 6.2 毫秒。滿載時延遲會到數秒，因為發佈比投遞快，事件在佇列裡排隊。

**用量的，不用猜的。** 壓測找出佇列第一版設計的缺陷，之後三個版本[在同一台機器上輪流量測](https://github.com/eric861129/Golang-Project/actions/runs/52692963597)，各三輪。每秒投遞數，中位數與範圍：

| 版本 | 一個端點 | 四個端點 | 白領次數（一個端點） |
| --- | ---: | ---: | ---: |
| 第一版設計 | 446（421–551） | 2,288（1,949–3,122） | 9,463–16,761 |
| 依容量領取 | 978（967–1,052） | 1,740（1,689–4,221） | 0 |
| 加大連線池 | 1,131（1,013–1,138） | 5,069（1,855–5,217） | 0 |

只有一個端點時，第一項修改在每一輪都讓吞吐變成 1.9 到 2.3 倍，之後就接近測試設定的每端點每秒 1,000 筆限速，再快也量不出來。四個端點的數字在共用的 CI 機器上起伏太大，證明不了什麼，既不能說加大連線池有效，也不能說第一項修改有害。

## 從哪裡看起

| 想評估什麼 | 看這裡 |
| --- | --- |
| 並行與關機 | [`internal/dispatch/dispatcher.go`](internal/dispatch/dispatcher.go) |
| 佇列 | [`internal/postgres/queue.go`](internal/postgres/queue.go) |
| 控制時間的測試 | [`internal/dispatch/dispatcher_test.go`](internal/dispatch/dispatcher_test.go) |
| 砍行程測試 | [`cmd/hookrelay/main_test.go`](cmd/hookrelay/main_test.go) |
| 取捨 | [`docs/adr`](docs/adr) |

[MIT 授權](LICENSE)
