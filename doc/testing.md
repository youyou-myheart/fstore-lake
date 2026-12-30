# fstore-lake 测试文档

## 测试分层与覆盖范围

| 测试层级 | 文件路径 | 核心验证点 |
| :--- | :--- | :--- |
| **列存单元测试** | `internal/columnar/columnar_test.go` | `FLK1` 编解码、NULL 位图、词典/Delta/XOR、Min/Max Zone Map & Bloom 裁剪、`ReadBlobRange` 投影下推 |
| **Catalog 单元测试** | `internal/catalog/catalog_test.go` | FMeta CAS ACID 提交、分区裁剪、Time Travel、Schema 演化、`OPTIMIZE` 冷合并、`VACUUM` 物理删除、Iceberg REST API |
| **SQL & 联邦单元测试** | `internal/sql/engine_test.go` | Hive DDL、Hash Join、Group By/Having、CTE、窗口函数、`EXPLAIN`、CTAS、Time Travel、4 个生态联邦 TVF |
| **PGWire 单元测试** | `internal/pgwire/pgwire_test.go` | PostgreSQL v3 SSL 协商、Startup 握手、Simple Query (`RowDescription` / `DataRow` / `CommandComplete`) |
| **端到端 / 故障 / 准入测试** | `tests/e2e_fault_gate_test.go` | 重启恢复、8 并发写入 CAS 冲突重试无丢写、瞬时存储故障回滚、200 次 Zone Map 裁剪 0 Blob 读准入门禁 |
| **真 9 节点 FStore 联调** | `scripts/linux-vm.sh verify-all` | 真 `libfstore_c.so` + 9 节点 FStore 集群上的 HTTP SQL、Iceberg REST、PGWire、Cold EC `OPTIMIZE` 与 `SIGKILL` 恢复 |

## 执行命令

> 所有流水线均基于 **Docker Linux (`golang:1.24-bookworm`)** 容器执行，禁用 macOS 原生宿主机直跑，保证本地与 GitHub Actions CI (`container: golang:1.24-bookworm`) 环境 100% 一致。

```bash
# 全量 Docker Linux 流水线（自动启动 golang:1.24-bookworm 容器运行 vet + UT -race + E2E/Fault/Gate -race + Bench）
make pipeline

# 自定义镜像版本
PIPELINE_IMAGE=golang:1.24-bookworm bash scripts/run_pipeline.sh
```
