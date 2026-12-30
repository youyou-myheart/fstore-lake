# fstore-lake 使用指南

## 1. 启动服务

```bash
make build

# 内存开发模式（内置 HTTP SQL + Iceberg REST :9400 及 PostgreSQL v3 :5432）
./bin/fstore-lake --listen=:9400 --pg-listen=:5432

# 生产模式（连接真 FStore 热池 + 冷 EC 池，并开启全生态联邦查询）
./bin/fstore-lake \
  --listen=:9400 --pg-listen=:5432 \
  --fstore-master=127.0.0.1:8100 --fstore-hot-pool=default --fstore-cold-pool=ec_cold \
  --fstream-url=http://127.0.0.1:9200 \
  --ftsdb-url=http://127.0.0.1:9300 \
  --indexer-url=http://127.0.0.1:9107
```

## 2. 使用 `flsql` 或 `psql` 执行类 Hive SQL

```bash
# 交互式 CLI（类似 hive / beeline）
./bin/flsql --server=http://127.0.0.1:9400

# 单条执行
./bin/flsql --server=http://127.0.0.1:9400 -e "SHOW DATABASES"

# 使用标准 PostgreSQL 客户端直连
psql -h 127.0.0.1 -p 5432 -U postgres -d default -c "SELECT version();"
```

## 3. 典型湖仓与联邦 SQL 示例

```sql
CREATE DATABASE IF NOT EXISTS analytics;
CREATE TABLE analytics.orders (oid BIGINT, uid BIGINT, amount DOUBLE, dt STRING) PARTITIONED BY (dt);
INSERT INTO analytics.orders VALUES (1, 10, 99.5, '2026-12-27'), (2, 20, 150.0, '2026-12-27');

-- 分区裁剪 + 窗口函数
SELECT uid, amount, ROW_NUMBER() OVER (PARTITION BY dt ORDER BY amount DESC) AS rn
FROM analytics.orders WHERE dt = '2026-12-27';

-- 冷分层合并 + 孤儿清理 + Time Travel
OPTIMIZE TABLE analytics.orders TO COLD;
SELECT COUNT(*) FROM analytics.orders FOR VERSION AS OF 2;
VACUUM TABLE analytics.orders RETAIN 2 VERSIONS;

-- 流批一体：从 fstream 实时消费写入湖仓表
INSERT INTO analytics.orders
SELECT offset, 0, 1.0, '2026-12-27' FROM fstream_topic('orders', 0, 0, 100);

-- 多模态 SQL + 向量检索联邦查询
SELECT rank, score, bucket, key, snippet FROM vecdb_search('FStore erasure coding', 5);
```

## 4. Docker Compose & Kubernetes Helm

```bash
docker compose -f deploy/docker-compose.yml up --build
helm install fstore-lake deploy/helm/ --set fstore.master=fstore-master:8100
```
