package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"

	"github.com/youyou-myheart/fstore-lake/internal/catalog"
	"github.com/youyou-myheart/fstore-lake/internal/sql"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

func readPGMsg(t *testing.T, c net.Conn) (byte, []byte) {
	t.Helper()
	var hdr [5]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		t.Fatal(err)
	}
	l := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	body := make([]byte, l)
	if l > 0 {
		if _, err := io.ReadFull(c, body); err != nil {
			t.Fatal(err)
		}
	}
	return hdr[0], body
}

func TestPGWireV3HandshakeAndSimpleQuery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mem := storage.NewMemory()
	defer mem.Close()

	cat := catalog.New(mem)
	eng := sql.NewEngine(cat, sql.FederationConfig{})
	srv, err := Start(ctx, "127.0.0.1:0", eng)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. SSLRequest -> expects 'N'
	var ssl [8]byte
	binary.BigEndian.PutUint32(ssl[0:4], 8)
	binary.BigEndian.PutUint32(ssl[4:8], 80877103)
	_, _ = conn.Write(ssl[:])
	var resp [1]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil || resp[0] != 'N' {
		t.Fatalf("expected SSL decline 'N', got %q err=%v", resp[0], err)
	}

	// 2. StartupMessage v3.0
	var startup bytes.Buffer
	_ = binary.Write(&startup, binary.BigEndian, int32(0))
	_ = binary.Write(&startup, binary.BigEndian, int32(196608)) // 3.0
	startup.WriteString("user\x00postgres\x00database\x00default\x00\x00")
	sb := startup.Bytes()
	binary.BigEndian.PutUint32(sb[0:4], uint32(len(sb)))
	_, _ = conn.Write(sb)

	// Drain startup messages until ReadyForQuery ('Z')
	for {
		mt, _ := readPGMsg(t, conn)
		if mt == 'Z' {
			break
		}
	}

	// 3. Send Simple Query ('Q'): SELECT 1 + 41 AS answer
	q := "SELECT 1 + 41 AS answer\x00"
	var qbuf bytes.Buffer
	qbuf.WriteByte('Q')
	_ = binary.Write(&qbuf, binary.BigEndian, int32(4+len(q)))
	qbuf.WriteString(q)
	_, _ = conn.Write(qbuf.Bytes())

	sawRowDesc, sawDataRow, sawComplete := false, false, false
	for {
		mt, body := readPGMsg(t, conn)
		switch mt {
		case 'T':
			sawRowDesc = true
		case 'D':
			sawDataRow = bytes.Contains(body, []byte("42"))
		case 'C':
			sawComplete = true
		case 'Z':
			goto done
		}
	}
done:
	if !sawRowDesc || !sawDataRow || !sawComplete {
		t.Fatalf("pgwire query mismatch: rowDesc=%v dataRow=%v complete=%v", sawRowDesc, sawDataRow, sawComplete)
	}
}
