# fstore-lake 特性说明

## 1. Apache Iceberg REST Catalog 兼容
- 暴露标准 `/v1/config`、`/v1/namespaces`、`/v1/namespaces/{ns}/tables`（GET/POST/DELETE）端点；
- 返回 Iceberg v2 元数据结构（`format-version: 2`、`table-uuid`、`schemas`、`partition-specs`、`current-snapshot-id`、`snapshots`），可无缝对接 DuckDB、Spark、Trino、Flink、PyIceberg。

## 2. 类 Hive / ANSI SQL 能力
- **DDL 与管理**：`CREATE/DROP DATABASE`、`CREATE [EXTERNAL] TABLE ... PARTITIONED BY (...)`、CTAS（`CREATE TABLE ... AS SELECT ...`）、`ALTER TABLE ... ADD COLUMN`、`SHOW DATABASES/TABLES/PARTITIONS/SNAPSHOTS`、`DESCRIBE`、`EXPLAIN`。
- **湖仓治理**：
  - `OPTIMIZE TABLE tbl [TO COLD]`：按分区合并小文件至 FStore Cold RS EC 池；
  - `VACUUM TABLE tbl [RETAIN n VERSIONS]`：过期历史快照并物理 `DeleteBlob` 回收空间；
  - `ROLLBACK TABLE tbl TO VERSION n`：一键回滚至历史版本；
  - `FOR VERSION AS OF n` / `FOR TIMESTAMP AS OF ts`：ACID Time Travel 历史快照查询。
- **分析型查询**：`WITH` CTE、多表 `INNER/LEFT/RIGHT JOIN`（等值自动走 Hash Join）、`WHERE`（`= != < <= > >= AND OR NOT LIKE IN BETWEEN IS [NOT] NULL`）、`GROUP BY / HAVING`（`COUNT/SUM/AVG/MIN/MAX`）、窗口函数（`ROW_NUMBER`/`RANK`/`SUM`/`AVG`/`COUNT OVER (PARTITION BY ... ORDER BY ...)`）、`CASE WHEN`、`DISTINCT`、`ORDER BY`、`LIMIT/OFFSET`。

## 3. FStore 全生态联邦 SQL（多模态湖仓一体）
- `fstream_topic('topic' [, partition, offset, limit])`：直连 `fstream` 消费实时消息流，支持 `INSERT INTO lake.tbl SELECT ... FROM fstream_topic(...)` 流批一体入湖；
- `ftsdb_query('promql' [, start_ms, end_ms])`：将 Prometheus 指标作为 SQL 表关联分析；
- `ftsdb_logs('logql' [, start_ns, end_ns])`：将 Loki 日志作为 SQL 表关联分析；
- `vecdb_search('query_text' [, k])`：直连 `fos-indexer`/`vecdb` RAG 检索，实现结构化表 + 向量检索多模态 JOIN。

## 4. 多协议接入与运维治理
- **PostgreSQL v3 线协议（`pgwire`）**：`psql`、DBeaver、DataGrip、Grafana 直接连接；
- **HTTP SQL (`/v1/sql`) + `flsql` 交互式 CLI**；
- 集成 `fstore-rsm/pkg/httpx`（Bearer 鉴权、租户限流、W3C Trace-ID、Prometheus 延迟直方图、TLS）及 Dockerfile / Docker Compose / Kubernetes Helm Chart。
