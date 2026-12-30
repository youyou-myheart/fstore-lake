package columnar

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

const fileMagic = "FLK1"

// DataType represents a SQL column type in FStore-Lake.
type DataType string

const (
	TypeInt64     DataType = "BIGINT"
	TypeFloat64   DataType = "DOUBLE"
	TypeString    DataType = "STRING"
	TypeBool      DataType = "BOOLEAN"
	TypeTimestamp DataType = "TIMESTAMP"
)

// NormalizeType normalizes SQL/Hive type aliases into canonical DataType.
func NormalizeType(raw string) (DataType, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "INT", "INTEGER", "BIGINT", "INT64", "LONG":
		return TypeInt64, nil
	case "FLOAT", "DOUBLE", "FLOAT64", "REAL", "DECIMAL", "NUMERIC":
		return TypeFloat64, nil
	case "STRING", "VARCHAR", "TEXT", "CHAR":
		return TypeString, nil
	case "BOOL", "BOOLEAN":
		return TypeBool, nil
	case "TIMESTAMP", "DATETIME":
		return TypeTimestamp, nil
	default:
		return "", fmt.Errorf("unsupported column type %q", raw)
	}
}

// ColumnSchema defines one table column.
type ColumnSchema struct {
	ID       int      `json:"id"`
	Name     string   `json:"name"`
	Type     DataType `json:"type"`
	Nullable bool     `json:"nullable"`
}

// Value is a compact tagged SQL value supporting NULL and typed comparisons.
type Value struct {
	Null bool
	Type DataType
	I64  int64 // used for BIGINT and TIMESTAMP (unix ms)
	F64  float64
	Str  string
	Bool bool
}

func NullVal() Value                 { return Value{Null: true} }
func IntVal(v int64) Value           { return Value{Type: TypeInt64, I64: v} }
func FloatVal(v float64) Value       { return Value{Type: TypeFloat64, F64: v} }
func StringVal(v string) Value       { return Value{Type: TypeString, Str: v} }
func BoolVal(v bool) Value           { return Value{Type: TypeBool, Bool: v} }
func TimestampVal(ms int64) Value    { return Value{Type: TypeTimestamp, I64: ms} }

func (v Value) AsFloat() (float64, bool) {
	if v.Null {
		return 0, false
	}
	switch v.Type {
	case TypeInt64, TypeTimestamp:
		return float64(v.I64), true
	case TypeFloat64:
		return v.F64, true
	case TypeString:
		f, err := strconv.ParseFloat(v.Str, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func (v Value) AsInt() (int64, bool) {
	if v.Null {
		return 0, false
	}
	switch v.Type {
	case TypeInt64, TypeTimestamp:
		return v.I64, true
	case TypeFloat64:
		return int64(v.F64), true
	case TypeString:
		i, err := strconv.ParseInt(v.Str, 10, 64)
		return i, err == nil
	default:
		return 0, false
	}
}

func (v Value) String() string {
	if v.Null {
		return "NULL"
	}
	switch v.Type {
	case TypeInt64:
		return strconv.FormatInt(v.I64, 10)
	case TypeFloat64:
		return strconv.FormatFloat(v.F64, 'f', -1, 64)
	case TypeString:
		return v.Str
	case TypeBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case TypeTimestamp:
		return time.UnixMilli(v.I64).UTC().Format(time.RFC3339)
	default:
		return ""
	}
}

func (v Value) RawGo() any {
	if v.Null {
		return nil
	}
	switch v.Type {
	case TypeInt64, TypeTimestamp:
		return v.I64
	case TypeFloat64:
		return v.F64
	case TypeString:
		return v.Str
	case TypeBool:
		return v.Bool
	default:
		return nil
	}
}

// CastValue coerces a Value to the target DataType.
func CastValue(v Value, target DataType) (Value, error) {
	if v.Null {
		return Value{Null: true, Type: target}, nil
	}
	if v.Type == target {
		return v, nil
	}
	switch target {
	case TypeInt64:
		if i, ok := v.AsInt(); ok {
			return IntVal(i), nil
		}
		return Value{}, fmt.Errorf("cannot cast %q to BIGINT", v.String())
	case TypeTimestamp:
		if i, ok := v.AsInt(); ok {
			return TimestampVal(i), nil
		}
		if t, err := time.Parse(time.RFC3339, v.Str); err == nil {
			return TimestampVal(t.UnixMilli()), nil
		}
		return Value{}, fmt.Errorf("cannot cast %q to TIMESTAMP", v.String())
	case TypeFloat64:
		if f, ok := v.AsFloat(); ok {
			return FloatVal(f), nil
		}
		return Value{}, fmt.Errorf("cannot cast %q to DOUBLE", v.String())
	case TypeString:
		return StringVal(v.String()), nil
	case TypeBool:
		switch strings.ToLower(v.String()) {
		case "true", "1", "t", "yes":
			return BoolVal(true), nil
		case "false", "0", "f", "no":
			return BoolVal(false), nil
		}
		return Value{}, fmt.Errorf("cannot cast %q to BOOLEAN", v.String())
	}
	return v, nil
}

// CompareValues compares two non-null Values (-1, 0, +1). NULL sorts first.
func CompareValues(a, b Value) int {
	if a.Null && b.Null {
		return 0
	}
	if a.Null {
		return -1
	}
	if b.Null {
		return 1
	}
	if (a.Type == TypeInt64 || a.Type == TypeTimestamp) && (b.Type == TypeInt64 || b.Type == TypeTimestamp) {
		switch {
		case a.I64 < b.I64:
			return -1
		case a.I64 > b.I64:
			return 1
		default:
			return 0
		}
	}
	if a.Type == TypeFloat64 || b.Type == TypeFloat64 {
		af, aok := a.AsFloat()
		bf, bok := b.AsFloat()
		if aok && bok {
			switch {
			case af < bf:
				return -1
			case af > bf:
				return 1
			default:
				return 0
			}
		}
	}
	if a.Type == TypeBool && b.Type == TypeBool {
		if a.Bool == b.Bool {
			return 0
		}
		if !a.Bool {
			return -1
		}
		return 1
	}
	as, bs := a.String(), b.String()
	switch {
	case as < bs:
		return -1
	case as > bs:
		return 1
	default:
		return 0
	}
}

// ColumnStats stores Zone Map bounds (Min/Max/NullCount) and a 512-bit Equality Bloom Filter
// for zero-read file pruning during analytical scans.
type ColumnStats struct {
	Name      string    `json:"name"`
	Type      DataType  `json:"type"`
	NullCount uint64    `json:"null_count"`
	Min       string    `json:"min,omitempty"`
	Max       string    `json:"max,omitempty"`
	HasBounds bool      `json:"has_bounds"`
	Bloom     [8]uint64 `json:"bloom,omitempty"`
}

func bloomHashStr(s string) (uint64, uint64) {
	const (
		offset uint64 = 14695981039346656037
		prime  uint64 = 1099511628211
	)
	h1 := offset
	for i := 0; i < len(s); i++ {
		h1 ^= uint64(s[i])
		h1 *= prime
	}
	h2 := (h1>>32)|(h1<<32) ^ 0x9e3779b97f4a7c15
	return h1, h2
}

func BloomAdd(b *[8]uint64, s string) {
	h1, h2 := bloomHashStr(s)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & 511
		b[bit>>6] |= 1 << (bit & 63)
	}
}

func BloomMayContain(b *[8]uint64, s string) bool {
	if *b == ([8]uint64{}) {
		return true
	}
	h1, h2 := bloomHashStr(s)
	for i := uint64(0); i < 4; i++ {
		bit := (h1 + i*h2) & 511
		if (b[bit>>6] & (1 << (bit & 63))) == 0 {
			return false
		}
	}
	return true
}

// CanPruneByStats returns true if a predicate `col op val` is GUARANTEED false for every row
// in a data file based on its Min/Max Zone Map and 512-bit Equality Bloom Filter!
func CanPruneByStats(st ColumnStats, op string, target Value) bool {
	if target.Null || !st.HasBounds {
		return false
	}
	minV, err1 := CastValue(StringVal(st.Min), st.Type)
	maxV, err2 := CastValue(StringVal(st.Max), st.Type)
	if err1 != nil || err2 != nil {
		return false
	}
	tCast, err3 := CastValue(target, st.Type)
	if err3 != nil {
		return false
	}
	switch op {
	case "=":
		if CompareValues(tCast, minV) < 0 || CompareValues(tCast, maxV) > 0 {
			return true
		}
		if !BloomMayContain(&st.Bloom, tCast.String()) {
			return true
		}
	case "<":
		// all rows >= minV; if minV >= target then no row < target
		if CompareValues(minV, tCast) >= 0 {
			return true
		}
	case "<=":
		if CompareValues(minV, tCast) > 0 {
			return true
		}
	case ">":
		if CompareValues(maxV, tCast) <= 0 {
			return true
		}
	case ">=":
		if CompareValues(maxV, tCast) < 0 {
			return true
		}
	}
	return false
}

// Batch is a columnar batch of rows.
type Batch struct {
	Schema  []ColumnSchema
	NumRows int
	Columns [][]Value // [colIdx][rowIdx]
}

// ColumnChunkMeta locates one compressed column inside an FLK1 Blob for projection pushdown.
type ColumnChunkMeta struct {
	Name       string   `json:"name"`
	Type       DataType `json:"type"`
	ByteOffset uint32   `json:"byte_offset"`
	ByteLength uint32   `json:"byte_length"`
}

func flateCompress(raw []byte) []byte {
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write(raw)
	_ = w.Close()
	return buf.Bytes()
}

func flateDecompress(comp []byte) ([]byte, error) {
	r := flate.NewReader(bytes.NewReader(comp))
	defer r.Close()
	return io.ReadAll(r)
}

func encodeColumn(col []Value, dt DataType) ([]byte, ColumnStats) {
	var buf bytes.Buffer
	n := len(col)
	// Null bitmap: ceil(n/8) bytes
	bmLen := (n + 7) / 8
	bm := make([]byte, bmLen)
	st := ColumnStats{Type: dt}
	var minV, maxV Value

	for i, v := range col {
		if v.Null {
			bm[i>>3] |= 1 << (uint(i) & 7)
			st.NullCount++
			continue
		}
		BloomAdd(&st.Bloom, v.String())
		if !st.HasBounds {
			minV, maxV = v, v
			st.HasBounds = true
		} else {
			if CompareValues(v, minV) < 0 {
				minV = v
			}
			if CompareValues(v, maxV) > 0 {
				maxV = v
			}
		}
	}
	if st.HasBounds {
		st.Min = minV.String()
		st.Max = maxV.String()
	}

	var scratch [10]byte
	putUV := func(u uint64) {
		k := binary.PutUvarint(scratch[:], u)
		buf.Write(scratch[:k])
	}
	putV := func(v int64) {
		k := binary.PutVarint(scratch[:], v)
		buf.Write(scratch[:k])
	}

	putUV(uint64(n))
	buf.Write(bm)
	switch dt {
	case TypeInt64, TypeTimestamp:
		// Delta encoding for sorted/monotone integers & timestamps
		var prev int64
		for _, v := range col {
			if v.Null {
				continue
			}
			putV(v.I64 - prev)
			prev = v.I64
		}
	case TypeFloat64:
		var prev uint64
		for _, v := range col {
			if v.Null {
				continue
			}
			bits := math.Float64bits(v.F64)
			putUV(bits ^ prev)
			prev = bits
		}
	case TypeBool:
		for _, v := range col {
			if v.Null {
				continue
			}
			if v.Bool {
				buf.WriteByte(1)
			} else {
				buf.WriteByte(0)
			}
		}
	case TypeString:
		// Dictionary encoding when cardinality is low, plain length-prefixed otherwise
		dictIdx := make(map[string]uint32)
		var dict []string
		indices := make([]uint32, 0, n)
		useDict := true
		for _, v := range col {
			if v.Null {
				continue
			}
			idx, ok := dictIdx[v.Str]
			if !ok {
				if len(dict) >= 4096 {
					useDict = false
					break
				}
				idx = uint32(len(dict))
				dictIdx[v.Str] = idx
				dict = append(dict, v.Str)
			}
			indices = append(indices, idx)
		}
		if useDict && len(dict) > 0 && len(dict)*2 <= len(indices)+4 {
			buf.WriteByte(1) // dict mode
			putUV(uint64(len(dict)))
			for _, s := range dict {
				putUV(uint64(len(s)))
				buf.WriteString(s)
			}
			for _, idx := range indices {
				putUV(uint64(idx))
			}
		} else {
			buf.WriteByte(0) // plain mode
			for _, v := range col {
				if v.Null {
					continue
				}
				putUV(uint64(len(v.Str)))
				buf.WriteString(v.Str)
			}
		}
	}
	return flateCompress(buf.Bytes()), st
}

func decodeColumn(comp []byte, dt DataType) ([]Value, error) {
	raw, err := flateDecompress(comp)
	if err != nil {
		return nil, err
	}
	r := bytes.NewReader(raw)
	nU64, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	n := int(nU64)
	bmLen := (n + 7) / 8
	bm := make([]byte, bmLen)
	if _, err := io.ReadFull(r, bm); err != nil {
		return nil, err
	}
	out := make([]Value, n)
	isNull := func(i int) bool { return (bm[i>>3] & (1 << (uint(i) & 7))) != 0 }

	switch dt {
	case TypeInt64, TypeTimestamp:
		var prev int64
		for i := 0; i < n; i++ {
			if isNull(i) {
				out[i] = Value{Null: true, Type: dt}
				continue
			}
			d, err := binary.ReadVarint(r)
			if err != nil {
				return nil, err
			}
			prev += d
			out[i] = Value{Type: dt, I64: prev}
		}
	case TypeFloat64:
		var prev uint64
		for i := 0; i < n; i++ {
			if isNull(i) {
				out[i] = Value{Null: true, Type: dt}
				continue
			}
			x, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, err
			}
			prev ^= x
			out[i] = Value{Type: dt, F64: math.Float64frombits(prev)}
		}
	case TypeBool:
		for i := 0; i < n; i++ {
			if isNull(i) {
				out[i] = Value{Null: true, Type: dt}
				continue
			}
			b, err := r.ReadByte()
			if err != nil {
				return nil, err
			}
			out[i] = Value{Type: dt, Bool: b != 0}
		}
	case TypeString:
		mode, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if mode == 1 {
			dn, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, err
			}
			dict := make([]string, dn)
			for j := uint64(0); j < dn; j++ {
				sl, err := binary.ReadUvarint(r)
				if err != nil {
					return nil, err
				}
				sb := make([]byte, sl)
				if _, err := io.ReadFull(r, sb); err != nil {
					return nil, err
				}
				dict[j] = string(sb)
			}
			for i := 0; i < n; i++ {
				if isNull(i) {
					out[i] = Value{Null: true, Type: dt}
					continue
				}
				idx, err := binary.ReadUvarint(r)
				if err != nil || int(idx) >= len(dict) {
					return nil, errors.New("columnar: corrupt string dict index")
				}
				out[i] = StringVal(dict[idx])
			}
		} else {
			for i := 0; i < n; i++ {
				if isNull(i) {
					out[i] = Value{Null: true, Type: dt}
					continue
				}
				sl, err := binary.ReadUvarint(r)
				if err != nil {
					return nil, err
				}
				sb := make([]byte, sl)
				if _, err := io.ReadFull(r, sb); err != nil {
					return nil, err
				}
				out[i] = StringVal(string(sb))
			}
		}
	}
	return out, nil
}

// EncodeBatch packs a columnar Batch into an immutable FLK1 file with a trailing Column Directory
// (supporting per-column projection pushdown via ReadBlobRange) and returns per-column Zone Maps + Bloom Filters.
// Layout: "FLK1"(4B) | [compressed column_0]...[compressed column_k] | [footer] | footerOffset(4B) | "FLK1"(4B)
func EncodeBatch(b Batch) ([]byte, []ColumnStats, error) {
	if len(b.Schema) != len(b.Columns) {
		return nil, nil, errors.New("columnar: schema/column length mismatch")
	}
	var out bytes.Buffer
	out.WriteString(fileMagic)

	metas := make([]ColumnChunkMeta, len(b.Schema))
	stats := make([]ColumnStats, len(b.Schema))
	for i, colSchema := range b.Schema {
		comp, st := encodeColumn(b.Columns[i], colSchema.Type)
		st.Name = colSchema.Name
		stats[i] = st
		metas[i] = ColumnChunkMeta{
			Name:       colSchema.Name,
			Type:       colSchema.Type,
			ByteOffset: uint32(out.Len()),
			ByteLength: uint32(len(comp)),
		}
		out.Write(comp)
	}

	footerOff := uint32(out.Len())
	var scratch [8]byte
	binary.LittleEndian.PutUint32(scratch[:4], uint32(b.NumRows))
	out.Write(scratch[:4])
	binary.LittleEndian.PutUint32(scratch[:4], uint32(len(metas)))
	out.Write(scratch[:4])
	for _, m := range metas {
		binary.LittleEndian.PutUint16(scratch[:2], uint16(len(m.Name)))
		out.Write(scratch[:2])
		out.WriteString(m.Name)
		binary.LittleEndian.PutUint16(scratch[:2], uint16(len(m.Type)))
		out.Write(scratch[:2])
		out.WriteString(string(m.Type))
		binary.LittleEndian.PutUint32(scratch[:4], m.ByteOffset)
		out.Write(scratch[:4])
		binary.LittleEndian.PutUint32(scratch[:4], m.ByteLength)
		out.Write(scratch[:4])
	}
	binary.LittleEndian.PutUint32(scratch[:4], footerOff)
	out.Write(scratch[:4])
	out.WriteString(fileMagic)
	return out.Bytes(), stats, nil
}

func parseFooter(raw []byte) (int, []ColumnChunkMeta, error) {
	if len(raw) < 8 {
		return 0, nil, errors.New("columnar: truncated FLK1 footer")
	}
	numRows := int(binary.LittleEndian.Uint32(raw[0:4]))
	numCols := int(binary.LittleEndian.Uint32(raw[4:8]))
	pos := 8
	metas := make([]ColumnChunkMeta, numCols)
	for i := 0; i < numCols; i++ {
		if pos+2 > len(raw) {
			return 0, nil, io.ErrUnexpectedEOF
		}
		nl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		name := string(raw[pos : pos+nl])
		pos += nl
		tl := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		dt := DataType(raw[pos : pos+tl])
		pos += tl
		off := binary.LittleEndian.Uint32(raw[pos : pos+4])
		pos += 4
		length := binary.LittleEndian.Uint32(raw[pos : pos+4])
		pos += 4
		metas[i] = ColumnChunkMeta{Name: name, Type: dt, ByteOffset: off, ByteLength: length}
	}
	return numRows, metas, nil
}

// DecodeBatch decodes selected columns (nil/empty = all columns) from an FLK1 byte slice.
func DecodeBatch(data []byte, neededCols []string) (Batch, error) {
	if len(data) < 12 || string(data[:4]) != fileMagic || string(data[len(data)-4:]) != fileMagic {
		return Batch{}, errors.New("columnar: invalid FLK1 magic")
	}
	footerOff := binary.LittleEndian.Uint32(data[len(data)-8 : len(data)-4])
	if int(footerOff) < 4 || int(footerOff) >= len(data)-8 {
		return Batch{}, errors.New("columnar: corrupt FLK1 footer offset")
	}
	numRows, metas, err := parseFooter(data[footerOff : len(data)-8])
	if err != nil {
		return Batch{}, err
	}
	want := make(map[string]bool, len(neededCols))
	for _, c := range neededCols {
		want[strings.ToLower(c)] = true
	}
	var outSchema []ColumnSchema
	var outCols [][]Value
	for i, m := range metas {
		if len(want) > 0 && !want[strings.ToLower(m.Name)] {
			continue
		}
		end := uint64(m.ByteOffset) + uint64(m.ByteLength)
		if end > uint64(footerOff) {
			return Batch{}, errors.New("columnar: corrupt column bounds")
		}
		vals, err := decodeColumn(data[m.ByteOffset:end], m.Type)
		if err != nil {
			return Batch{}, err
		}
		outSchema = append(outSchema, ColumnSchema{ID: i + 1, Name: m.Name, Type: m.Type, Nullable: true})
		outCols = append(outCols, vals)
	}
	return Batch{Schema: outSchema, NumRows: numRows, Columns: outCols}, nil
}

// ReadBatchProjected reads ONLY the FLK1 footer + the compressed byte ranges of `neededCols`
// directly from FStore via ReadBlobRange (true columnar projection pushdown!).
func ReadBatchProjected(ctx context.Context, backend storage.Backend, tier storage.Tier, seqID, blobLen uint64, neededCols []string) (Batch, error) {
	if blobLen < 16 {
		return Batch{}, errors.New("columnar: blob too small")
	}
	tail, err := backend.ReadBlobRange(ctx, tier, seqID, blobLen-8, 8)
	if err != nil || len(tail) != 8 || string(tail[4:8]) != fileMagic {
		return Batch{}, fmt.Errorf("columnar: read FLK1 tail: %w", err)
	}
	footerOff := uint64(binary.LittleEndian.Uint32(tail[0:4]))
	footerBytes, err := backend.ReadBlobRange(ctx, tier, seqID, footerOff, (blobLen-8)-footerOff)
	if err != nil {
		return Batch{}, err
	}
	numRows, metas, err := parseFooter(footerBytes)
	if err != nil {
		return Batch{}, err
	}
	want := make(map[string]bool, len(neededCols))
	for _, c := range neededCols {
		want[strings.ToLower(c)] = true
	}
	var outSchema []ColumnSchema
	var outCols [][]Value
	for i, m := range metas {
		if len(want) > 0 && !want[strings.ToLower(m.Name)] {
			continue
		}
		comp, err := backend.ReadBlobRange(ctx, tier, seqID, uint64(m.ByteOffset), uint64(m.ByteLength))
		if err != nil {
			return Batch{}, err
		}
		vals, err := decodeColumn(comp, m.Type)
		if err != nil {
			return Batch{}, err
		}
		outSchema = append(outSchema, ColumnSchema{ID: i + 1, Name: m.Name, Type: m.Type, Nullable: true})
		outCols = append(outCols, vals)
	}
	return Batch{Schema: outSchema, NumRows: numRows, Columns: outCols}, nil
}
