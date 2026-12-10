package controller

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/golang/snappy"
	clconfig "github.com/metrico/cloki-config"
	clokiconfig "github.com/metrico/cloki-config/config"
	"github.com/metrico/qryn/v5/writer/config"
	customErrors "github.com/metrico/qryn/v5/writer/utils/errors"
)

const testBodyLimit = 1 << 20

// runOverallContext runs WithOverallContextMiddleware on a request with the
// given Content-Encoding and body, under a 1 MiB decompressed-body limit.
func runOverallContext(t *testing.T, encoding string, body []byte) (*http.Request, error) {
	t.Helper()
	old := config.Cloki
	setting := &clokiconfig.ClokiBaseSettingServer{}
	setting.SYSTEM_SETTINGS.OTLPMaxMessageSize = testBodyLimit
	config.Cloki = &clconfig.ClokiConfig{Setting: setting}
	t.Cleanup(func() { config.Cloki = old })

	req := httptest.NewRequest("POST", "/loki/api/v1/push", bytes.NewReader(body))
	req.Header.Set("Content-Encoding", encoding)
	pre := WithOverallContextMiddleware(&PusherCtx{}).PreRequest[0]
	return req, pre(httptest.NewRecorder(), req)
}

func gzipBytes(t *testing.T, n int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := io.CopyN(zw, zeroReader{}, n); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func wantStatus(t *testing.T, err error, code int) {
	t.Helper()
	e, ok := err.(customErrors.IQrynError)
	if !ok {
		t.Fatalf("expected an error with status %d, got %v", code, err)
	}
	if e.GetCode() != code {
		t.Fatalf("expected status %d, got %d (%v)", code, e.GetCode(), err)
	}
}

func TestOverallContext_GzipWithinLimit(t *testing.T) {
	req, err := runOverallContext(t, "gzip", gzipBytes(t, testBodyLimit))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != testBodyLimit {
		t.Fatalf("expected %d decompressed bytes, got %d", testBodyLimit, len(got))
	}
}

// A small gzip body that decompresses past the limit is rejected, rather than
// handed to a parser that reads it all into memory.
func TestOverallContext_GzipBombRejected(t *testing.T) {
	_, err := runOverallContext(t, "gzip", gzipBytes(t, testBodyLimit+1))
	wantStatus(t, err, http.StatusRequestEntityTooLarge)
}

func TestOverallContext_CorruptGzipRejected(t *testing.T) {
	body := gzipBytes(t, 1024)
	_, err := runOverallContext(t, "gzip", body[:len(body)-8])
	wantStatus(t, err, http.StatusBadRequest)
}

func TestOverallContext_SnappyWithinLimit(t *testing.T) {
	want := []byte(`{"streams":[]}`)
	req, err := runOverallContext(t, "snappy", snappy.Encode(nil, want))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(req.Body)
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// A few bytes whose snappy header declares a 4 GiB decoded length are
// rejected before snappy.Decode allocates that length.
func TestOverallContext_SnappyDeclaredLengthRejected(t *testing.T) {
	body := binary.AppendUvarint(nil, 0xffffffff)
	body = append(body, 0x00)
	_, err := runOverallContext(t, "snappy", body)
	wantStatus(t, err, http.StatusRequestEntityTooLarge)
}

// Senders that label a plain body as snappy still get it through unchanged.
func TestOverallContext_SnappyFallbackToPlainBody(t *testing.T) {
	want := []byte(`{"streams":[]}`)
	req, err := runOverallContext(t, "snappy", want)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(req.Body)
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}
