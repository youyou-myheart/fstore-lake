# fstore-lake

**FStore 原生云数据湖仓 & 类 Hive SQL 联邦分析引擎**

`fstore-lake` 是基于 [FStore](https://github.com/youyou-myheart/FStore) 与 [fstore-rsm](https://github.com/youyou-myheart/fstore-rsm) 构建的纯 Go、零外挂数据库（无需 MySQL/PostgreSQL/JVM）湖仓一体引擎：

- **FMeta CAS ACID Catalog & Apache Iceberg REST Catalog**：表元数据直接存于 `FStore FMeta`，利用单表乐观 CAS 实现严格快照隔离、Schema 演化、Time Travel 与回滚；同时暴露标准 **Iceberg REST Catalog API** 供 DuckDB / Spark / Trino / Flink 直连。
- **`FLK1` 列式压缩存储**：支持 Delta / XOR / 词典编码、列级 Min/Max Zone Map + 512-bit Bloom 过滤，以及按列 `ReadBlobRange` 投影下推；内置 `OPTIMIZE TABLE ... TO COLD` 合并小文件入 Cold RS EC 池，`VACUUM TABLE` 物理回收孤儿 Blob。
- **内置类 Hive / ANSI SQL 引擎 + 全生态联邦查询**：支持 DDL/DML、CTAS、CTE、Hash Join、Group By/Having、窗口函数、`EXPLAIN`、Time Travel，并通过表函数直接联查 **`fstream`** 实时流、**`ftsdb`** 时序/日志与 **`vecdb`/`fos-indexer`** 向量检索。
- **多协议开箱即用**：内置 **PostgreSQL v3 线协议（`pgwire`）**（`psql`/DBeaver/Grafana 直连）、HTTP SQL 网关与类 Beeline 交互式 **`flsql`** CLI。

完整文档目录请见 [doc/README.md](doc/README.md)。
