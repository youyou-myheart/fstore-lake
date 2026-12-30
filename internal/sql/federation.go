package sql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/youyou-myheart/fstore-lake/internal/columnar"
)

// FederationConfig connects fstore-lake SQL table-valued functions directly to sibling
// FStore ecosystem services (fstream, ftsdb, fos-indexer/vecdb) for multimodal federated SQL!
type FederationConfig struct {
	FStreamURL string
	FTSDBURL   string
	IndexerURL string
	AuthToken  string
	HTTPClient *http.Client
}

func (e *Engine) evalTVF(ctx context.Context, tr TableRef) (ResultSet, error) {
	evalArg := func(idx int) (columnar.Value, bool) {
		if idx >= len(tr.TVFArgs) {
			return columnar.NullVal(), false
		}
		v, err := evalScalarExpr(tr.TVFArgs[idx], nil, nil)
		if err != nil {
			return columnar.NullVal(), false
		}
		return v, true
	}
	client := e.fed.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	doReq := func(req *http.Request) (*http.Response, error) {
		if e.fed.AuthToken != "" {
			req.Header.Set("Authorization", "Bearer "+e.fed.AuthToken)
		}
		return client.Do(req)
	}

	switch tr.TVFName {
	case "fstream_topic":
		// fstream_topic('topic' [, partition [, offset [, limit]]])
		if e.fed.FStreamURL == "" {
			return ResultSet{}, fmt.Errorf("sql: fstream federation URL not configured")
		}
		topicV, ok := evalArg(0)
		if !ok {
			return ResultSet{}, fmt.Errorf("sql: fstream_topic requires topic name")
		}
		part := int64(0)
		if v, ok := evalArg(1); ok {
			part, _ = v.AsInt()
		}
		offset := int64(0)
		if v, ok := evalArg(2); ok {
			offset, _ = v.AsInt()
		}
		limit := int64(500)
		if v, ok := evalArg(3); ok {
			limit, _ = v.AsInt()
		}
		u := fmt.Sprintf("%s/v1/topics/%s/partitions/%d/consume?offset=%d&limit=%d",
			strings.TrimRight(e.fed.FStreamURL, "/"), url.PathEscape(topicV.String()), part, offset, limit)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		resp, err := doReq(req)
		if err != nil {
			return ResultSet{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return ResultSet{}, fmt.Errorf("fstream HTTP %d", resp.StatusCode)
		}
		var body struct {
			Records []struct {
				Offset      int64  `json:"offset"`
				TimestampMS int64  `json:"timestamp_ms"`
				Key         []byte `json:"key"`
				Value       []byte `json:"value"`
			} `json:"records"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return ResultSet{}, err
		}
		cols := []columnar.ColumnSchema{
			{Name: "offset", Type: columnar.TypeInt64},
			{Name: "timestamp_ms", Type: columnar.TypeTimestamp},
			{Name: "key", Type: columnar.TypeString},
			{Name: "value", Type: columnar.TypeString},
		}
		rows := make([][]columnar.Value, len(body.Records))
		for i, r := range body.Records {
			rows[i] = []columnar.Value{
				columnar.IntVal(r.Offset),
				columnar.TimestampVal(r.TimestampMS),
				columnar.StringVal(string(r.Key)),
				columnar.StringVal(string(r.Value)),
			}
		}
		return ResultSet{Columns: cols, Rows: rows}, nil

	case "ftsdb_query":
		// ftsdb_query('promql' [, start_ms [, end_ms]])
		if e.fed.FTSDBURL == "" {
			return ResultSet{}, fmt.Errorf("sql: ftsdb federation URL not configured")
		}
		qV, ok := evalArg(0)
		if !ok {
			return ResultSet{}, fmt.Errorf("sql: ftsdb_query requires PromQL expression")
		}
		startMS := int64(0)
		if v, ok := evalArg(1); ok {
			startMS, _ = v.AsInt()
		}
		endMS := time.Now().UnixMilli()
		if v, ok := evalArg(2); ok {
			endMS, _ = v.AsInt()
		}
		u := fmt.Sprintf("%s/api/v1/query_range?query=%s&start=%d&end=%d",
			strings.TrimRight(e.fed.FTSDBURL, "/"), url.QueryEscape(qV.String()), startMS, endMS)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		resp, err := doReq(req)
		if err != nil {
			return ResultSet{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return ResultSet{}, fmt.Errorf("ftsdb HTTP %d", resp.StatusCode)
		}
		var body struct {
			Data struct {
				Result []struct {
					Labels  map[string]string `json:"labels"`
					Samples []struct {
						T int64   `json:"t"`
						V float64 `json:"v"`
					} `json:"samples"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return ResultSet{}, err
		}
		cols := []columnar.ColumnSchema{
			{Name: "metric", Type: columnar.TypeString},
			{Name: "labels", Type: columnar.TypeString},
			{Name: "timestamp_ms", Type: columnar.TypeTimestamp},
			{Name: "value", Type: columnar.TypeFloat64},
		}
		var rows [][]columnar.Value
		for _, s := range body.Data.Result {
			ljson, _ := json.Marshal(s.Labels)
			for _, sp := range s.Samples {
				rows = append(rows, []columnar.Value{
					columnar.StringVal(s.Labels["__name__"]),
					columnar.StringVal(string(ljson)),
					columnar.TimestampVal(sp.T),
					columnar.FloatVal(sp.V),
				})
			}
		}
		return ResultSet{Columns: cols, Rows: rows}, nil

	case "ftsdb_logs":
		// ftsdb_logs('logql' [, start_ns [, end_ns]])
		if e.fed.FTSDBURL == "" {
			return ResultSet{}, fmt.Errorf("sql: ftsdb federation URL not configured")
		}
		qV, ok := evalArg(0)
		if !ok {
			return ResultSet{}, fmt.Errorf("sql: ftsdb_logs requires LogQL expression")
		}
		startNS, endNS := int64(0), int64(0)
		if v, ok := evalArg(1); ok {
			startNS, _ = v.AsInt()
		}
		if v, ok := evalArg(2); ok {
			endNS, _ = v.AsInt()
		}
		u := fmt.Sprintf("%s/loki/api/v1/query_range?query=%s&start=%d&end=%d",
			strings.TrimRight(e.fed.FTSDBURL, "/"), url.QueryEscape(qV.String()), startNS, endNS)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		resp, err := doReq(req)
		if err != nil {
			return ResultSet{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return ResultSet{}, fmt.Errorf("ftsdb logs HTTP %d", resp.StatusCode)
		}
		var body struct {
			Data struct {
				Result []struct {
					Stream  map[string]string `json:"stream"`
					Entries []struct {
						TsNS int64  `json:"ts_ns"`
						Line string `json:"line"`
					} `json:"entries"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return ResultSet{}, err
		}
		cols := []columnar.ColumnSchema{
			{Name: "service", Type: columnar.TypeString},
			{Name: "labels", Type: columnar.TypeString},
			{Name: "timestamp_ns", Type: columnar.TypeInt64},
			{Name: "line", Type: columnar.TypeString},
		}
		var rows [][]columnar.Value
		for _, s := range body.Data.Result {
			ljson, _ := json.Marshal(s.Stream)
			for _, en := range s.Entries {
				rows = append(rows, []columnar.Value{
					columnar.StringVal(s.Stream["service"]),
					columnar.StringVal(string(ljson)),
					columnar.IntVal(en.TsNS),
					columnar.StringVal(en.Line),
				})
			}
		}
		return ResultSet{Columns: cols, Rows: rows}, nil

	case "vecdb_search":
		// vecdb_search('query text' [, k])
		if e.fed.IndexerURL == "" {
			return ResultSet{}, fmt.Errorf("sql: indexer/vecdb federation URL not configured")
		}
		qV, ok := evalArg(0)
		if !ok {
			return ResultSet{}, fmt.Errorf("sql: vecdb_search requires query text")
		}
		k := int64(5)
		if v, ok := evalArg(1); ok {
			k, _ = v.AsInt()
		}
		payload, _ := json.Marshal(map[string]any{"query": qV.String(), "k": k})
		u := strings.TrimRight(e.fed.IndexerURL, "/") + "/v1/rag/query"
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		resp, err := doReq(req)
		if err != nil {
			return ResultSet{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return ResultSet{}, fmt.Errorf("vecdb rag HTTP %d", resp.StatusCode)
		}
		var rag struct {
			Citations []struct {
				Rank       int     `json:"rank"`
				Bucket     string  `json:"bucket"`
				Key        string  `json:"key"`
				ChunkIndex int     `json:"chunk_index"`
				FinalScore float64 `json:"final_score"`
				Snippet    string  `json:"snippet"`
			} `json:"citations"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&rag); err != nil {
			return ResultSet{}, err
		}
		cols := []columnar.ColumnSchema{
			{Name: "rank", Type: columnar.TypeInt64},
			{Name: "score", Type: columnar.TypeFloat64},
			{Name: "bucket", Type: columnar.TypeString},
			{Name: "key", Type: columnar.TypeString},
			{Name: "chunk_index", Type: columnar.TypeInt64},
			{Name: "snippet", Type: columnar.TypeString},
		}
		rows := make([][]columnar.Value, len(rag.Citations))
		for i, c := range rag.Citations {
			rows[i] = []columnar.Value{
				columnar.IntVal(int64(c.Rank)),
				columnar.FloatVal(c.FinalScore),
				columnar.StringVal(c.Bucket),
				columnar.StringVal(c.Key),
				columnar.IntVal(int64(c.ChunkIndex)),
				columnar.StringVal(c.Snippet),
			}
		}
		return ResultSet{Columns: cols, Rows: rows}, nil

	default:
		return ResultSet{}, fmt.Errorf("sql: unknown table function %q", tr.TVFName)
	}
}
