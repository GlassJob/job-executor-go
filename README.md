# job-executor-go

把你的 Go 程序接到 GlassJob，由任务中心按定时或手动触发来执行。程序启动后会一直连着中心，中心下发任务时调用你注册的函数。

## 安装

```bash
go get github.com/GlassJob/job-executor-go
```

## 跑起来

准备好三样东西：任务中心的 WebSocket 地址、服务编码、执行器凭据。凭据在任务中心的「凭据」里创建，不是管理后台登录用的客户端密钥。

```go
package main

import (
	"context"
	"log"

	"github.com/GlassJob/job-executor-go/jobcenter"
)

func main() {
	cfg := jobcenter.Config{
		Endpoint:         "ws://127.0.0.1:8080/v1/executor/ws",
		ServiceCode:      "sdk.demo",
		CredentialID:     "凭据 ID",
		CredentialSecret: "凭据密钥",
		InstanceKey:      "go-executor-1", // 同一台机器上要固定，便于认出是哪一个执行器
	}
	client, err := jobcenter.NewClient(cfg)
	if err != nil {
		log.Fatal(err)
	}

	_ = client.RegisterJob(jobcenter.NewJob("my.job", func(ctx context.Context, job *jobcenter.JobContext) error {
		var in struct {
			Name string `json:"name"`
		}
		_ = job.Bind(&in)
		job.Log().Info("开始", "name", in.Name)
		return job.SetResult(map[string]any{"ok": true})
	}).Name("我的任务").Cron("0 0 2 * * *").Timezone("Asia/Shanghai").
		Incremental().BuiltinCompensation().Cancellable())

	if err := client.Start(context.Background()); err != nil {
		log.Fatal(err)
	}
}
```

`NewJob` 只收任务编码和处理函数。名称、Cron、时区、超时和其他特征用链式方法补上，不调用就不会上传。

- `Cron`：6 段，从秒开始，例如 `0 0 2 * * *` 表示每天 2:00。
- `Timezone`：例如 `Asia/Shanghai`。不填则按任务中心的默认时区。
- `Timeout`：秒数。不调用就是不超时。
- `Incremental` / `Full` / `Mixed`：数据范围。增量或混合任务会禁止并发，并用游标补偿。
- `BuiltinCompensation`：错过的触发只补跑一次，失败最多再试 3 次。`NoCompensation` 则跳过、不重试。不调用这两项，中心不改错过策略。
- `Cancellable`：处理函数会在 `ctx.Done()` 时停下来。不调用时，已经派发出去的执行不能从管理端取消。

函数返回 `nil` 表示成功。普通错误不会自动重试；需要重试时返回 `jobcenter.Retryable(err, "错误码")`。明确不要重试时用 `jobcenter.NonRetryable(err, "错误码")`。平台是否重试还要看上面的补偿方式。

## 要填的配置

| 配置 | 必填 | 说明 |
|------|------|------|
| `Endpoint` | 是 | 任务中心地址，形如 `ws://主机:8080/v1/executor/ws` |
| `ServiceCode` | 是 | 服务编码，和任务中心里的服务一致 |
| `CredentialID` / `CredentialSecret` | 是 | 执行器凭据。也可以只填 `Credential`，格式 `jcs_<id>.<secret>` |
| `InstanceKey` | 否 | 实例名称，最长 128 字。不填则用「主机名-进程号」 |
| `Environment` | 否 | 环境名，默认 `dev` |
| `DataDir` | 否 | 网络断开时暂存执行结果的目录，默认 `./data`。也可用环境变量 `JC_DATA_DIR` |

## 任务里可以做什么

- `job.Bind(&v)`：读入这次执行带的参数。
- `job.Log().Info(...)`：写一条日志，任务中心执行详情里能看到。
- `job.Progress(50, "做到一半")`：上报进度。
- `job.SetResult(...)`：成功时交回结果。
- `job.BindState` / `job.Checkpoint` / `job.SetNextState`：读写这个任务的游标，下次执行还能接着用。
- `ctx.Done()`：任务被取消或超过截止时间时会关闭，函数里应尽快返回。

执行器与中心短暂断开时，正在跑的任务不会停。重连后会把结果补报上去。任务已经跑完但中心还没恢复时，结果先写在 `DataDir` 里，中心恢复或执行器重启后再交。

## License

[Apache License 2.0](LICENSE)。
