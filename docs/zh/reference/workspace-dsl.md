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

生成模板不会覆盖现有文件。默认检查和预览不会读取凭据。远端作业只接受已解析的工作区，不能引用主机文件、环境变量或本地目录。

## 在同一会话使用本地与远程目录

远端连接名必须由客户端配置。下例将 prod 的查询发往 sg。

```toml
[catalogs.prod]
type = "remote"
compute = "sg"
```

## 检查字段来源和读取权限

目录、表、视图都支持可选的 `description`，可记录业务口径或注意事项。没有文件后缀或以斜杠结尾的本地路径推断为目录。带后缀的目录请写成 `archive.2026/` 或显式指定类型，单个数据文件请放在 `tables` 下。

使用 `plan --format json` 查看合并后的工作区和字段来源 `sources`。键使用 JSON Pointer，例如 `/catalogs/raw/uri`。来源标注文件、选中的配置、推断或默认值。凭据保留环境变量名或文件路径，明文值脱敏。

`goose workspace check Goosefile.toml --online` 实际解析凭据、打开表、绑定视图并列出目录内容。检查远程计算时需显式指定文件，以核验已配置连接的作业列表读取权限。检查不会写入数据，也不能证明有写权限。

## 保存会话

在本地 REPL 中输入以下命令。

```text
ATTACH './events' AS raw;
CREATE VIEW recent AS SELECT * FROM raw.events LIMIT 10;
SET timezone = 'UTC';
.workspace save snapshot.toml
```

省略路径时保存到 `Goosefile.toml`。命令行可用 `goose workspace save snapshot.toml -w base.toml --profile batch -c "SET timezone = 'UTC'"` 导出选定配置，可重复使用 `-c` 添加会话声明。导出不会执行查询、复制数据或保存临时表。已存在的目标文件或明文凭据会导致导出失败。请使用环境变量或文件引用。
