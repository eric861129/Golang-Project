# 用 C#／.NET 的觀念讀這個 Go 專案

這份對照表寫給熟悉 ASP.NET Core、第一次讀 Go 的人。每一列都指向這個 repo 裡實際的程式碼。

## 對照表

| .NET 的做法 | 這裡的 Go 做法 | 位置 |
| --- | --- | --- |
| `Program.cs` 加 DI 容器 | 在一個函式裡手動組裝，缺相依套件時直接編譯失敗 | `internal/app/app.go` 的 `New` |
| `BackgroundService` | 一個會阻塞的 `Run(ctx)`，由 `errgroup` 一起啟動、一起停止 | `internal/dispatch/dispatcher.go` |
| `CancellationToken` | `context.Context`，固定是第一個參數 | 所有 I/O 函式 |
| `IHostApplicationLifetime` | `signal.NotifyContext`，收到 SIGTERM 就取消 context | `cmd/hookrelay/main.go` |
| `SemaphoreSlim` | 有緩衝的 channel，容量就是同時執行上限 | `Dispatcher.Run` 的 `slots` |
| Polly 的 retry 與 circuit breaker | 重試是純函式，斷路器不到 90 行 | `internal/domain/retry.go`、`internal/breaker` |
| Minimal API、Controller | 標準函式庫的 `http.ServeMux` 樣式路由 | `internal/httpapi/httpapi.go` |
| Middleware pipeline | 接收 `http.Handler`、回傳 `http.Handler` 的函式 | 同上 |
| `ProblemDetails` 與例外處理 middleware | 錯誤是回傳值，集中在一處轉成狀態碼 | `internal/httpapi/errors.go` |
| EF Core | 手寫 SQL 加 `pgx` | `internal/postgres` |
| `FakeTimeProvider` | `testing/synctest`，整個測試的時間都是模擬的 | `internal/dispatch/dispatcher_test.go` |
| xUnit `[Theory]` | 表格驅動測試 | `internal/domain/retry_test.go` |
| `WebApplicationFactory` | 直接啟動組裝好的程式，連真的資料庫 | `internal/app/app_test.go` |

## 三個需要換腦袋的地方

**介面由使用端宣告。** C# 習慣在實作旁邊定義 `IDeliveryStore`，再讓類別宣告它實作了哪個介面。Go 的型別不需要宣告：`dispatch` 自己寫下它要的四個方法，`postgres.Store` 剛好有，就能傳進去。所以 `dispatch` 完全不知道 PostgreSQL 的存在，測試也能直接換成記憶體版本。

**錯誤是值，不是例外。** 呼叫端看得到每一個可能失敗的地方，代價是 `if err != nil` 很多。判斷錯誤種類時用 `errors.Is` 和 `errors.AsType`，作用類似 `catch (NotFoundException)`，只是不會跳出目前的流程。

**取消不等於停止。** 在 .NET 把 `stoppingToken` 一路傳下去，關機時進行中的請求會一起被取消。這裡刻意用 `context.WithoutCancel` 切斷：收到關機訊號後不再領新工作，但已經送出的請求可以在期限內跑完。這是 `Dispatcher.Run` 最值得細看的地方。

## 建議的閱讀順序

1. `internal/domain`：有哪些狀態，重試怎麼決定
2. `internal/postgres/queue.go`：`Claim` 那段 SQL 是整個系統的核心
3. `internal/dispatch/dispatcher.go`：並行與優雅關機
4. `cmd/hookrelay/main_test.go`：真的砍掉行程，確認事件沒有遺失
