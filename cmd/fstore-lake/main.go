package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/youyou-myheart/fstore-lake/internal/catalog"
	"github.com/youyou-myheart/fstore-lake/internal/pgwire"
	"github.com/youyou-myheart/fstore-lake/internal/sql"
	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func main() {
	listen := flag.String("listen", ":9400", "HTTP SQL + Apache Iceberg REST Catalog listen address")
	pgListen := flag.String("pg-listen", ":5432", "optional PostgreSQL v3 wire protocol listen address (empty to disable)")
	master := flag.String("fstore-master", os.Getenv("FSTORE_MASTER"), "FStore FMaster endpoint (empty = memory backend)")
	hotPool := flag.String("fstore-hot-pool", os.Getenv("FSTORE_HOT_POOL"), "FStore hot pool name")
	coldPool := flag.String("fstore-cold-pool", os.Getenv("FSTORE_COLD_POOL"), "optional FStore cold EC pool name")
	fstreamURL := flag.String("fstream-url", os.Getenv("FSTREAM_URL"), "optional fstream HTTP URL for fstream_topic() federation")
	ftsdbURL := flag.String("ftsdb-url", os.Getenv("FTSDB_URL"), "optional ftsdb HTTP URL for ftsdb_query()/ftsdb_logs() federation")
	indexerURL := flag.String("indexer-url", os.Getenv("INDEXER_URL"), "optional fos-indexer HTTP URL for vecdb_search() federation")
	authToken := flag.String("auth-token", os.Getenv("API_AUTH_TOKEN"), "optional Bearer/API-Key auth token")
	rateRPS := flag.Float64("rate-limit-rps", 0, "optional per-tenant RPS rate limit (0=disabled)")
	tlsCert := flag.String("tls-cert", "", "optional TLS cert file")
	tlsKey := flag.String("tls-key", "", "optional TLS key file")
	flag.Parse()

	var backend storage.Backend
	var err error
	if *master != "" {
		backend, err = storage.OpenFStore(storage.FStoreOptions{
			Master:   *master,
			HotPool:  *hotPool,
			ColdPool: *coldPool,
		})
		if err != nil {
			log.Fatalf("open fstore backend: %v", err)
		}
	} else {
		backend = storage.NewMemory()
	}
	defer backend.Close()

	cat := catalog.New(backend)
	eng := sql.NewEngine(cat, sql.FederationConfig{
		FStreamURL: *fstreamURL,
		FTSDBURL:   *ftsdbURL,
		IndexerURL: *indexerURL,
		AuthToken:  *authToken,
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *pgListen != "" {
		pgSrv, err := pgwire.Start(ctx, *pgListen, eng)
		if err != nil {
			log.Fatalf("start pgwire server: %v", err)
		}
		defer pgSrv.Close()
		log.Printf("fstore-lake PostgreSQL v3 wire gateway listening on %s", pgSrv.Addr())
	}

	mw := httpx.NewMiddleware(httpx.Config{
		Service:      "fstore_lake",
		AuthToken:    *authToken,
		RateLimitRPS: *rateRPS,
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","service":"fstore-lake"}`))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		st := cat.Stats()
		fmt.Fprintf(w, "fstore_lake_queries_total %d\n", eng.QueriesTotal())
		fmt.Fprintf(w, "fstore_lake_catalog_commits_total %d\n", st.CommitsTotal)
		fmt.Fprintf(w, "fstore_lake_catalog_conflicts_total %d\n", st.ConflictsTotal)
		fmt.Fprintf(w, "fstore_lake_files_pruned_total %d\n", st.FilesPruned)
		fmt.Fprintf(w, "fstore_lake_files_scanned_total %d\n", st.FilesScanned)
		fmt.Fprintf(w, "fstore_lake_compactions_total %d\n", st.Compactions)
		fmt.Fprintf(w, "fstore_lake_vacuums_total %d\n", st.Vacuums)
		fmt.Fprintf(w, "fstore_lake_file_cache_hits_total %d\n", st.CacheStats.Hits)
		mw.WritePrometheusMetrics(w)
	})
	mux.HandleFunc("POST /v1/sql", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Query string `json:"query"`
			SQL   string `json:"sql"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		q := req.Query
		if q == "" {
			q = req.SQL
		}
		res, err := eng.Execute(r.Context(), q)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(res)
	})

	// Mount standard Apache Iceberg REST Catalog endpoints (/v1/config, /v1/namespaces, /v1/namespaces/{ns}/tables...)
	cat.RegisterIcebergREST(mux)

	log.Printf("fstore-lake HTTP SQL + Iceberg REST Catalog listening on %s (fstore-master=%q)", *listen, *master)
	if err := httpx.ListenAndServe(ctx, *listen, mw.Wrap(mux), *tlsCert, *tlsKey); err != nil {
		log.Fatal(err)
	}
}
