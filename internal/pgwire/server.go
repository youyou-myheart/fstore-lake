package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"

	"github.com/youyou-myheart/fstore-lake/internal/columnar"
	"github.com/youyou-myheart/fstore-lake/internal/sql"
)

// Server implements PostgreSQL Wire Protocol v3.0 (Simple Query Protocol) so standard
// psql, DBeaver, DataGrip, Superset, and Grafana PostgreSQL datasources connect directly.
type Server struct {
	engine   *sql.Engine
	listener net.Listener
	wg       sync.WaitGroup
}

func Start(ctx context.Context, addr string, engine *sql.Engine) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &Server{engine: engine, listener: ln}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Add(1)
			go func(c net.Conn) {
				defer s.wg.Done()
				defer c.Close()
				s.serveConn(ctx, c)
			}(conn)
		}
	}()
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	return s, nil
}

func (s *Server) Addr() string { return s.listener.Addr().String() }

func (s *Server) Close() error {
	err := s.listener.Close()
	s.wg.Wait()
	return err
}

func (s *Server) serveConn(ctx context.Context, c net.Conn) {
	// 1. Startup handshake (handle optional SSLRequest 80877103 -> 'N')
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(c, hdr[:]); err != nil {
			return
		}
		length := int(binary.BigEndian.Uint32(hdr[0:4]))
		code := binary.BigEndian.Uint32(hdr[4:8])
		if code == 80877103 { // SSLRequest
			_, _ = c.Write([]byte{'N'})
			continue
		}
		if length > 8 && length < 1<<20 {
			rest := make([]byte, length-8)
			if _, err := io.ReadFull(c, rest); err != nil {
				return
			}
		}
		break
	}

	// AuthenticationOk ('R', len=8, status=0) + ParameterStatus + ReadyForQuery ('Z', 'I')
	var boot bytes.Buffer
	writeMsg(&boot, 'R', []byte{0, 0, 0, 0})
	writeParamStatus(&boot, "server_version", "15.0 (FStore-Lake)")
	writeParamStatus(&boot, "client_encoding", "UTF8")
	writeMsg(&boot, 'Z', []byte{'I'})
	if _, err := c.Write(boot.Bytes()); err != nil {
		return
	}

	// 2. Message loop
	var mhdr [5]byte
	for {
		if _, err := io.ReadFull(c, mhdr[:]); err != nil {
			return
		}
		msgType := mhdr[0]
		msgLen := int(binary.BigEndian.Uint32(mhdr[1:5])) - 4
		if msgLen < 0 || msgLen > 32<<20 {
			return
		}
		body := make([]byte, msgLen)
		if msgLen > 0 {
			if _, err := io.ReadFull(c, body); err != nil {
				return
			}
		}
		switch msgType {
		case 'X': // Terminate
			return
		case 'Q': // Simple Query
			query := strings.TrimSpace(strings.TrimRight(string(body), "\x00"))
			var out bytes.Buffer
			s.handleQuery(ctx, &out, query)
			writeMsg(&out, 'Z', []byte{'I'})
			if _, err := c.Write(out.Bytes()); err != nil {
				return
			}
		default:
			var out bytes.Buffer
			writeError(&out, fmt.Sprintf("unsupported pgwire message type %q", msgType))
			writeMsg(&out, 'Z', []byte{'I'})
			if _, err := c.Write(out.Bytes()); err != nil {
				return
			}
		}
	}
}

func (s *Server) handleQuery(ctx context.Context, out *bytes.Buffer, query string) {
	if query == "" || query == ";" {
		writeMsg(out, 'I', nil) // EmptyQueryResponse
		return
	}
	up := strings.ToUpper(strings.TrimSpace(query))
	// Gracefully acknowledge psql/BI client session commands
	if strings.HasPrefix(up, "SET ") || strings.HasPrefix(up, "RESET ") || up == "BEGIN" || up == "COMMIT" || up == "ROLLBACK" {
		writeCommandComplete(out, "SET")
		return
	}

	res, err := s.engine.Execute(ctx, query)
	if err != nil {
		writeError(out, err.Error())
		return
	}
	if len(res.Columns) > 0 {
		writeRowDescription(out, res.Columns)
		for _, row := range res.Rows {
			writeDataRow(out, row)
		}
		writeCommandComplete(out, fmt.Sprintf("SELECT %d", len(res.Rows)))
		return
	}
	tag := res.Message
	if tag == "" {
		tag = "OK"
	}
	writeCommandComplete(out, tag)
}

func writeMsg(buf *bytes.Buffer, msgType byte, payload []byte) {
	buf.WriteByte(msgType)
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(4+len(payload)))
	buf.Write(l[:])
	buf.Write(payload)
}

func writeParamStatus(buf *bytes.Buffer, k, v string) {
	var p bytes.Buffer
	p.WriteString(k)
	p.WriteByte(0)
	p.WriteString(v)
	p.WriteByte(0)
	writeMsg(buf, 'S', p.Bytes())
}

func writeCommandComplete(buf *bytes.Buffer, tag string) {
	p := append([]byte(tag), 0)
	writeMsg(buf, 'C', p)
}

func writeError(buf *bytes.Buffer, msg string) {
	var p bytes.Buffer
	p.WriteByte('S')
	p.WriteString("ERROR")
	p.WriteByte(0)
	p.WriteByte('C')
	p.WriteString("42601")
	p.WriteByte(0)
	p.WriteByte('M')
	p.WriteString(msg)
	p.WriteByte(0)
	p.WriteByte(0)
	writeMsg(buf, 'E', p.Bytes())
}

func pgOID(dt columnar.DataType) uint32 {
	switch dt {
	case columnar.TypeInt64:
		return 20 // int8
	case columnar.TypeFloat64:
		return 701 // float8
	case columnar.TypeBool:
		return 16 // bool
	case columnar.TypeTimestamp:
		return 1184 // timestamptz
	default:
		return 25 // text
	}
}

func writeRowDescription(buf *bytes.Buffer, cols []columnar.ColumnSchema) {
	var p bytes.Buffer
	_ = binary.Write(&p, binary.BigEndian, int16(len(cols)))
	for _, c := range cols {
		p.WriteString(c.Name)
		p.WriteByte(0)
		_ = binary.Write(&p, binary.BigEndian, int32(0))       // table OID
		_ = binary.Write(&p, binary.BigEndian, int16(0))       // attr num
		_ = binary.Write(&p, binary.BigEndian, pgOID(c.Type))  // type OID
		_ = binary.Write(&p, binary.BigEndian, int16(-1))      // type size
		_ = binary.Write(&p, binary.BigEndian, int32(-1))      // type mod
		_ = binary.Write(&p, binary.BigEndian, int16(0))       // text format
	}
	writeMsg(buf, 'T', p.Bytes())
}

func writeDataRow(buf *bytes.Buffer, row []columnar.Value) {
	var p bytes.Buffer
	_ = binary.Write(&p, binary.BigEndian, int16(len(row)))
	for _, v := range row {
		if v.Null {
			_ = binary.Write(&p, binary.BigEndian, int32(-1))
			continue
		}
		s := v.String()
		_ = binary.Write(&p, binary.BigEndian, int32(len(s)))
		p.WriteString(s)
	}
	writeMsg(buf, 'D', p.Bytes())
}
