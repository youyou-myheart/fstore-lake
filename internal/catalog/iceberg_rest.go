package catalog

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/youyou-myheart/fstore-lake/internal/columnar"
)

// RegisterIcebergREST mounts standard Apache Iceberg REST Catalog endpoints on mux,
// allowing DuckDB, Trino, Spark, Flink, and PyIceberg to inspect and commit FStore-Lake tables.
func (c *Catalog) RegisterIcebergREST(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"defaults":  map[string]string{"warehouse": "fstore://lakehouse", "catalog-impl": "fstore-fmeta"},
			"overrides": map[string]string{},
		})
	})

	mux.HandleFunc("GET /v1/namespaces", func(w http.ResponseWriter, r *http.Request) {
		nss, err := c.ListNamespaces(r.Context())
		if err != nil {
			writeIcebergErr(w, http.StatusInternalServerError, err)
			return
		}
		list := make([][]string, len(nss))
		for i, ns := range nss {
			list[i] = []string{ns}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"namespaces": list})
	})

	mux.HandleFunc("POST /v1/namespaces", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Namespace  []string          `json:"namespace"`
			Properties map[string]string `json:"properties"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Namespace) == 0 {
			writeIcebergErr(w, http.StatusBadRequest, errors.New("namespace is required"))
			return
		}
		ns := strings.Join(req.Namespace, "_")
		if err := c.CreateNamespace(r.Context(), ns, req.Properties); err != nil {
			code := http.StatusInternalServerError
			if errors.Is(err, ErrNamespaceExists) {
				code = http.StatusConflict
			}
			writeIcebergErr(w, code, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"namespace": []string{ns}, "properties": req.Properties})
	})

	mux.HandleFunc("GET /v1/namespaces/{ns}", func(w http.ResponseWriter, r *http.Request) {
		ns := r.PathValue("ns")
		props, err := c.NamespaceProperties(r.Context(), ns)
		if err != nil {
			writeIcebergErr(w, http.StatusNotFound, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"namespace": []string{ns}, "properties": props})
	})

	mux.HandleFunc("DELETE /v1/namespaces/{ns}", func(w http.ResponseWriter, r *http.Request) {
		if err := c.DropNamespace(r.Context(), r.PathValue("ns")); err != nil {
			writeIcebergErr(w, http.StatusConflict, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /v1/namespaces/{ns}/tables", func(w http.ResponseWriter, r *http.Request) {
		ns := r.PathValue("ns")
		tbls, err := c.ListTables(r.Context(), ns)
		if err != nil {
			writeIcebergErr(w, http.StatusInternalServerError, err)
			return
		}
		idents := make([]map[string]any, len(tbls))
		for i, t := range tbls {
			idents[i] = map[string]any{"namespace": []string{ns}, "name": t}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"identifiers": idents})
	})

	mux.HandleFunc("POST /v1/namespaces/{ns}/tables", func(w http.ResponseWriter, r *http.Request) {
		ns := r.PathValue("ns")
		var req struct {
			Name   string `json:"name"`
			Schema struct {
				Fields []struct {
					ID       int    `json:"id"`
					Name     string `json:"name"`
					Type     string `json:"type"`
					Required bool   `json:"required"`
				} `json:"fields"`
			} `json:"schema"`
			PartitionSpec struct {
				Fields []struct {
					Name string `json:"name"`
				} `json:"fields"`
			} `json:"partition-spec"`
			Properties map[string]string `json:"properties"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Name == "" {
			writeIcebergErr(w, http.StatusBadRequest, errors.New("table name and schema are required"))
			return
		}
		cols := make([]columnar.ColumnSchema, len(req.Schema.Fields))
		for i, f := range req.Schema.Fields {
			dt, err := icebergTypeToColumnar(f.Type)
			if err != nil {
				writeIcebergErr(w, http.StatusBadRequest, err)
				return
			}
			cols[i] = columnar.ColumnSchema{ID: f.ID, Name: f.Name, Type: dt, Nullable: !f.Required}
		}
		var pcols []string
		for _, pf := range req.PartitionSpec.Fields {
			if pf.Name != "" {
				pcols = append(pcols, pf.Name)
			}
		}
		meta, err := c.CreateTable(r.Context(), ns, req.Name, cols, pcols, req.Properties)
		if err != nil {
			code := http.StatusInternalServerError
			if errors.Is(err, ErrTableExists) {
				code = http.StatusConflict
			}
			writeIcebergErr(w, code, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(toIcebergLoadTableResponse(meta))
	})

	mux.HandleFunc("GET /v1/namespaces/{ns}/tables/{table}", func(w http.ResponseWriter, r *http.Request) {
		meta, err := c.LoadTable(r.Context(), r.PathValue("ns"), r.PathValue("table"))
		if err != nil {
			writeIcebergErr(w, http.StatusNotFound, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(toIcebergLoadTableResponse(meta))
	})

	mux.HandleFunc("POST /v1/namespaces/{ns}/tables/{table}", func(w http.ResponseWriter, r *http.Request) {
		ns, tbl := r.PathValue("ns"), r.PathValue("table")
		var req struct {
			Updates []map[string]any `json:"updates"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeIcebergErr(w, http.StatusBadRequest, err)
			return
		}
		meta, err := c.commitTable(r.Context(), ns, tbl, func(m *TableMetadata) error {
			for _, u := range req.Updates {
				action, _ := u["action"].(string)
				switch action {
				case "set-properties":
					if props, ok := u["updates"].(map[string]any); ok {
						if m.Properties == nil {
							m.Properties = map[string]string{}
						}
						for k, v := range props {
							if s, ok := v.(string); ok {
								m.Properties[k] = s
							}
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			code := http.StatusInternalServerError
			if errors.Is(err, ErrCommitConflict) {
				code = http.StatusConflict
			} else if errors.Is(err, ErrTableNotFound) {
				code = http.StatusNotFound
			}
			writeIcebergErr(w, code, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(toIcebergLoadTableResponse(meta))
	})

	mux.HandleFunc("DELETE /v1/namespaces/{ns}/tables/{table}", func(w http.ResponseWriter, r *http.Request) {
		purge := r.URL.Query().Get("purgeRequested") == "true"
		if err := c.DropTable(r.Context(), r.PathValue("ns"), r.PathValue("table"), purge); err != nil {
			writeIcebergErr(w, http.StatusNotFound, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

func icebergTypeToColumnar(t string) (columnar.DataType, error) {
	switch strings.ToLower(t) {
	case "int", "long":
		return columnar.TypeInt64, nil
	case "float", "double":
		return columnar.TypeFloat64, nil
	case "string", "uuid":
		return columnar.TypeString, nil
	case "boolean":
		return columnar.TypeBool, nil
	case "timestamp", "timestamptz", "date":
		return columnar.TypeTimestamp, nil
	default:
		return columnar.NormalizeType(t)
	}
}

func columnarToIcebergType(dt columnar.DataType) string {
	switch dt {
	case columnar.TypeInt64:
		return "long"
	case columnar.TypeFloat64:
		return "double"
	case columnar.TypeString:
		return "string"
	case columnar.TypeBool:
		return "boolean"
	case columnar.TypeTimestamp:
		return "timestamptz"
	default:
		return "string"
	}
}

func toIcebergLoadTableResponse(meta TableMetadata) map[string]any {
	fields := make([]map[string]any, len(meta.Schema))
	for i, c := range meta.Schema {
		fields[i] = map[string]any{
			"id":       c.ID,
			"name":     c.Name,
			"required": !c.Nullable,
			"type":     columnarToIcebergType(c.Type),
		}
	}
	partFields := make([]map[string]any, len(meta.PartitionCols))
	for i, pc := range meta.PartitionCols {
		partFields[i] = map[string]any{
			"source-id": i + 1,
			"field-id":  1000 + i,
			"name":      pc,
			"transform": "identity",
		}
	}
	return map[string]any{
		"metadata-location": meta.Location + "/metadata/v" + json.Number(strings.TrimSpace(strconvFormat(meta.Version))).String() + ".metadata.json",
		"metadata": map[string]any{
			"format-version":      2,
			"table-uuid":          meta.TableUUID,
			"location":            meta.Location,
			"last-sequence-number": meta.Version,
			"last-updated-ms":     meta.LastUpdatedMS,
			"last-column-id":      meta.LastColumnID,
			"current-schema-id":   0,
			"schemas":             []map[string]any{{"type": "struct", "schema-id": 0, "fields": fields}},
			"default-spec-id":     0,
			"partition-specs":     []map[string]any{{"spec-id": 0, "fields": partFields}},
			"current-snapshot-id": meta.CurrentSnapshotID,
			"snapshots":           meta.Snapshots,
			"properties":          meta.Properties,
		},
	}
}

func strconvFormat(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func writeIcebergErr(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": err.Error(),
			"type":    http.StatusText(code),
			"code":    code,
		},
	})
}
