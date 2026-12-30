# fstore-lake 性能分析与优化

## 测试环境
- CPU：Apple M1（8 核 ARM64）
- Go：1.24.4

## 瓶颈定位与优化实测

### 瓶颈：`Catalog.LoadTable` 高频重复反序列化全量历史快照 JSON
- **现象**：在 20 个分区文件、每次查询仅命中 1 个分区的场景下，初版 `BenchmarkSQLZoneMapAndPartitionPruning` 耗时高达 `1,886,650 ns/op`（`585 KB/op`, `7,296 allocs/op`），准入测试 200 次 0-Blob 裁剪查询仅 `144 QPS`。
- **根因**：`LoadTable` 每次读出 FMeta `current` JSON 后都对全部历史 `Snapshots` 与 512-bit Bloom 数组执行 `json.Unmarshal`。
- **优化方案**：在 `Catalog` 引入 **零陈旧字节校验 `metaCache`**（`pkg/lru`）：每次查询仍从 FMeta 读取最新 `raw` 字节保证线性一致，但通过 `bytes.Equal(cached.raw, raw)` 命中后直接返回已解析的 `TableMetadata`，消除 97.5% 的内存分配。

### Before → After 实测对比

| 指标 | 优化前（Before） | 优化后（After） | 提升幅度 |
| :--- | :--- | :--- | :--- |
| `BenchmarkSQLZoneMapAndPartitionPruning-8` 耗时 | `1,886,650 ns/op` | **`47,463 ns/op`** | **39.7× 提速** |
| `BenchmarkSQLZoneMapAndPartitionPruning-8` 分配次数 | `7,296 allocs/op` | **`181 allocs/op`** | **减少 40.3×** |
| `TestAcceptanceGateLakehouse`（200 次全裁剪查询） | `1,385 ms`（`144 QPS`） | **`16.37 ms`（`12,221 QPS`）** | **84.6× 提速（0 FStore Blob 读）** |
| `BenchmarkSQLHashJoinAndGroupBy-8`（1000×100 行 JOIN+聚合） | — | **`441.7 µs/op`** | 单核 > 2,200 复杂分析查询/秒 |
