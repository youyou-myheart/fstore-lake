# fstore-lake 架构设计

## 1. 总体分层架构

```mermaid
flowchart TD
    Clients["BI / CLI / Engines<br/>psql / DBeaver / flsql / DuckDB / Spark / Trino"]
    PG["internal/pgwire<br/>PostgreSQL v3 Wire Protocol (:5432)"]
    HTTP["HTTP SQL (/v1/sql) +<br/>Apache Iceberg REST Catalog (:9400)"]
    SQL["internal/sql<br/>Hive/ANSI Parser + Optimizer + HashJoin/Agg/Window"]
    FED["FStore Ecosystem Federation TVFs<br/>fstream_topic / ftsdb_query / ftsdb_logs / vecdb_search"]
    CAT["internal/catalog<br/>FMeta CAS ACID Catalog + MetaCache + Optimize/Vacuum"]
    COL["internal/columnar<br/>FLK1 Columnar + ZoneMap + 512-bit Bloom + ReadBlobRange"]
    FS["FStore Cluster<br/>FMeta KV/CAS + Hot Multi-Replica + Cold RS EC Blobs"]

    Clients --> PG & HTTP
    PG --> SQL
    HTTP --> SQL & CAT
    SQL --> CAT & FED
    CAT --> COL --> FS
    CAT --> FS
```

## 2. FMeta CAS 零外挂 ACID 元数据模型
- 命名空间目录：`route_key = "lake-ns"`，Key 为 `ns/<database>`。
- 表索引：`route_key = "lake-idx:<database>"`，Key 为 `tbl/<table>`。
- 单表 ACID 状态：`route_key = "lake:<database>.<table>"`，Key 为 `current`，存储 Iceberg v2 对齐的 `TableMetadata`（含 Schema、PartitionCols、Snapshots 链与各 DataFile 统计信息）。
- 所有写提交（`AppendRows`、`AddColumn`、`OptimizeTable`、`VacuumTable`、`RollbackToVersion`）均通过 FMeta `ConditionalWrite(Compare{Value: prevRaw})` 乐观 CAS 完成，天然串行化并发写入，零 MySQL/PG 依赖。

## 3. `FLK1` 列式文件布局与投影下推
- 文件布局：`"FLK1"(4B) | [列0压缩块] ... [列k压缩块] | [Footer: 行数 + 各列偏移/长度] | footerOffset(4B) | "FLK1"(4B)`。
- 列编码策略：
  - `BIGINT`/`TIMESTAMP`：Null Bitmap + Delta Varint + Deflate；
  - `DOUBLE`：Null Bitmap + IEEE-754 XOR Uvarint + Deflate；
  - `STRING`：低基数自动词典编码（Dictionary），高基数回退长度前缀编码 + Deflate。
- 读优化：
  1. **三级文件裁剪**：Partition 精确匹配 → 列级 Min/Max Zone Map → 512-bit Equality Bloom Filter；
  2. **按列投影下推**：大文件仅通过 `ReadBlobRange` 读取 Footer 和 `SELECT/WHERE` 涉及的列字节区间；
  3. **零陈旧元数据缓存**：`metaCache` 以 FMeta 返回的精确 `raw` 字节做 `bytes.Equal` 校验，免去重复 `json.Unmarshal`。
