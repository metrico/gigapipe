package registry

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jmoiron/sqlx"
	"github.com/metrico/cloki-config/config"
	"github.com/metrico/qryn/v5/reader/model"
	"github.com/metrico/qryn/v5/reader/utils/dsn"
)

// dataDB is a database of the registry, connected with opts.
func dataDB(t *testing.T, opts *clickhouse.Options) *model.DataDatabasesMap {
	pool := sqlx.NewDb(clickhouse.OpenDB(opts), "clickhouse")
	t.Cleanup(func() { _ = pool.Close() })
	cfg := &config.ClokiBaseDataBase{}
	if opts.Protocol == clickhouse.HTTP {
		cfg.HttpPort = 8123
	}
	return &model.DataDatabasesMap{
		Config:  cfg,
		Session: &dsn.StableSqlxDBWrapper{DB: pool, GetDB: func() *sqlx.DB { return pool }},
	}
}

// A ping of a server that stops answering ends at its limit, well before opts'
// read timeout.
func testPingEndsAtItsLimit(t *testing.T, opts *clickhouse.Options) {
	const limit = 200 * time.Millisecond
	opts.ReadTimeout = 20 * time.Second
	start := time.Now()
	err := pingDB(dataDB(t, opts), limit)
	if err == nil {
		t.Error("ping of a hung server passed")
	}
	if took := time.Since(start); took < limit || took >= opts.ReadTimeout/2 {
		t.Errorf("ping took %v, limit %v: %v", took, limit, err)
	}
}

// hungNativeServer completes the native handshake and then never answers.
func hungNativeServer(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	putString := func(b []byte, s string) []byte {
		return append(binary.AppendUvarint(b, uint64(len(s))), s...)
	}
	hello := putString([]byte{0}, "hung")
	for _, v := range []uint64{25, 3, 54032} { // major, minor, revision
		hello = binary.AppendUvarint(hello, v)
	}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = conn.Write(hello)
				_, _ = io.Copy(io.Discard, conn)
			}()
		}
	}()
	return l.Addr().String()
}

func TestPingEndsAtItsLimit(t *testing.T) {
	testPingEndsAtItsLimit(t, &clickhouse.Options{Addr: []string{hungNativeServer(t)}})
}
