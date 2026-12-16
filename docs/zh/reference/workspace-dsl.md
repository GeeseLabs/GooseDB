# Goosefile 工作区

本地 SQL 会自动发现当前目录中唯一的 `Goosefile.toml`、`Goosefile.yaml`、`Goosefile.yml`、`Goosefile.json` 或无扩展名的 `Goosefile`。用 `-w FILE` 指定文件，用 `--no-workspace` 禁用自动发现。远程连接和服务端需要显式配置。

版本号可省略。显式指定时只接受整数 1。以 .goose 结尾的 URI 推断为单文件数据库，本地目录推断为 directory。其他类型请写明 type。目录和数据库默认只读。

```toml
[defaults]
use = "lake"

[catalogs.raw]
uri = "./events"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false

[limits]
timeout_ms = 30000
max_scan_bytes = "2 GiB"

[tables.events]
uri = "./events.csv"
format = "csv"

[views.recent]
sql = "SELECT * FROM events LIMIT 10"

[profiles.batch.defaults]
stage_execution_mode = "batch"
```

在文件开头使用 `include = ["base.toml"]`。加载器按顺序合并被引用的文件，再应用本文件和所选配置。相对路径以声明它的文件所在目录为基准。重复资源名会导致错误。视图只接受只读查询。

```sh
goose workspace init
goose workspace check
goose workspace plan --profile batch --format json
goose workspace diff base.toml candidate.toml
goose workspace schema
```

生成模板不会覆盖现有文件。检查和预览不会读取凭据。远端作业只接受已解析的工作区，不能引用主机文件、环境变量或本地目录。

## 在同一会话使用本地与远程目录

远端连接名必须由客户端配置。下例将 prod 的查询发往 sg。

```toml
[catalogs.prod]
type = "remote"
compute = "sg"
```
