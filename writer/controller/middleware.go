package controller

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/golang/snappy"
	"github.com/metrico/qryn/v5/writer/chwrapper"
	"github.com/metrico/qryn/v5/writer/service"
	"github.com/metrico/qryn/v5/writer/utils"
	"github.com/metrico/qryn/v5/writer/utils/errors"
)

var DbClient chwrapper.IChClient

func WithPreRequest(preRequest Requester) BuildOption {
	return func(ctx *PusherCtx) *PusherCtx {
		ctx.PreRequest = append(ctx.PreRequest, preRequest)
		return ctx
	}
}

func withPostRequest(postRequest Requester) BuildOption {
	return func(ctx *PusherCtx) *PusherCtx {
		ctx.PostRequest = append(ctx.PostRequest, postRequest)
		return ctx
	}
}

func withSimpleParser(contentType string, parser Parser) BuildOption {
	return func(ctx *PusherCtx) *PusherCtx {
		ctx.Parser[contentType] = func(w http.ResponseWriter, r *http.Request) error {
			// Assuming doParse function signature is compatible with Parser
			return doParse(r, parser)

		}
		return ctx
	}
}

func withComplexParser(contentType string, parser Parser, options ...BuildOption) BuildOption {
	pusherCtx := &PusherCtx{
		Parser: make(map[string]Requester),
	}

	// Apply options to pusherCtx
	for _, o := range options {
		pusherCtx = o(pusherCtx)
	}

	// Define parser for contentType
	pusherCtx.Parser["*"] = func(w http.ResponseWriter, r *http.Request) error {
		return doParse(r, parser)
	}

	// Return BuildOption function
	return func(ctx *PusherCtx) *PusherCtx {
		// Set the parser for contentType in ctx
		ctx.Parser[contentType] = pusherCtx.Do
		return ctx
	}
}

func withOkStatusAndBody(status int, body []byte) BuildOption {
	return func(ctx *PusherCtx) *PusherCtx {
		ctx.PostRequest = append(ctx.PostRequest, func(w http.ResponseWriter, r *http.Request) error {
			w.WriteHeader(status)
			w.Write(body)
			return nil
		})
		return ctx
	}
}

func withOkStatusAndJSONBody(status int, body map[string]any) BuildOption {
	return func(ctx *PusherCtx) *PusherCtx {
		ctx.PostRequest = append(ctx.PostRequest, func(w http.ResponseWriter, r *http.Request) error {
			// Marshal the JSON body
			respBody, err := json.Marshal(body)
			if err != nil {
				return err
			}
			w.WriteHeader(status)
			w.Write(respBody)
			return nil
		})
		return ctx
	}
}

func withParserContext(fn func(http.ResponseWriter, *http.Request, context.Context) (context.Context, error)) BuildOption {
	return WithPreRequest(func(w http.ResponseWriter, r *http.Request) error {
		ctx := r.Context()
		parserCtx, err := fn(w, r, ctx) // Pass writer, request, and context to the parser function
		if err != nil {
			return err
		}
		// Update the request context with the parser context
		*r = *r.WithContext(parserCtx)
		return nil
	})
}

var withUnsnappyRequest = WithPreRequest(func(w http.ResponseWriter, r *http.Request) error {
	compressed, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	ctx := r.Context()
	uncompressed, err := func() ([]byte, error) {
		uncompressedLen, err := snappy.DecodedLen(compressed)
		if err != nil {
			return nil, err
		}
		if uncompressedLen > 10*1024*1024 {
			return nil, errors.New400Error("body is too long")

		}
		uncompressed, err := snappy.Decode(nil, compressed)
		if err != nil {
			return nil, err
		}

		return uncompressed, nil
	}()
	if err != nil {
		ctx = context.WithValue(ctx, utils.ContextKeyBodyStream, bytes.NewBuffer(compressed))
		*r = *r.WithContext(ctx)
		// Sending the compressed body back
	} else {
		// Reset the request body with the uncompressed data
		ctx = context.WithValue(ctx, utils.ContextKeyBodyStream, bytes.NewBuffer(uncompressed))
		*r = *r.WithContext(ctx)
	}

	return nil
})

type readColser struct {
	io.Reader
}

func (rc readColser) Close() error { return nil }

// errBodyTooLarge rejects a request whose decompressed body exceeds maxSize.
func errBodyTooLarge(maxSize int) error {
	return &errors.QrynError{
		Code:    http.StatusRequestEntityTooLarge,
		Message: fmt.Sprintf("decompressed request body exceeds the %d byte limit", maxSize),
	}
}

func getAsyncMode(r *http.Request) int {
	header := r.Header.Get("X-Async-Insert")
	switch header {
	case "0":
		return service.INSERT_MODE_SYNC
	case "1":
		return service.INSERT_MODE_ASYNC
	default:
		return service.INSERT_MODE_DEFAULT
	}
}

var WithOverallContextMiddleware = WithPreRequest(func(w http.ResponseWriter, r *http.Request) error {
	dsn := strings.Clone(r.Header.Get("X-CH-DSN"))
	meta := strings.Clone(r.Header.Get("X-Scope-Meta"))
	strTTLDays := strings.Clone(r.Header.Get("X-Ttl-Days"))
	async := getAsyncMode(r)
	TTLDays := uint16(0)
	if strTTLDays != "" {
		iTTLDays, err := strconv.ParseUint(strTTLDays, 10, 16)
		if err == nil {
			TTLDays = uint16(iTTLDays)
		}
	}

	switch r.Header.Get("Content-Encoding") {
	case "":
		// No encoding, do nothing
	case "gzip":
		reader, err := gzip.NewReader(r.Body)
		if err != nil {
			return err
		}
		// Read at most one byte past the limit, so a highly compressed body
		// is rejected before it can fill memory.
		maxSize := OTLPMaxMessageSize()
		uncompressed, err := io.ReadAll(io.LimitReader(reader, int64(maxSize)+1))
		if err != nil {
			return errors.New400Error(fmt.Sprintf("invalid gzip body: %v", err))
		}
		if len(uncompressed) > maxSize {
			return errBodyTooLarge(maxSize)
		}
		r.Body = readColser{bytes.NewReader(uncompressed)}
	case "snappy":
		bBody, err := io.ReadAll(r.Body)
		if err != nil {
			return err
		}
		// snappy.Decode allocates the length the header declares before it
		// decodes anything, so check that length first.
		maxSize := OTLPMaxMessageSize()
		if n, err := snappy.DecodedLen(bBody); err == nil && n > maxSize {
			return errBodyTooLarge(maxSize)
		}
		uncompressed, err := snappy.Decode(nil, bBody)
		if err != nil {
			// Sometimes senders just send uncompressed data with content-encoding: snappy
			// Complete mess, 0 out of 10
			uncompressed = bBody
		}
		reader := bytes.NewReader(uncompressed)
		r.Body = readColser{reader}
	default:
		return errors.New400Error(fmt.Sprintf("%s encoding not supported", r.Header.Get("Content-Encoding")))
	}
	ctx := r.Context()
	// Modify context as needed
	ctx = context.WithValue(ctx, utils.ContextKeyDSN, dsn)
	//ctx = context.WithValue(ctx, "oid", oid)
	ctx = context.WithValue(ctx, utils.ContextKeyMeta, meta)
	ctx = context.WithValue(ctx, utils.ContextKeyTTLDays, TTLDays)
	ctx = context.WithValue(ctx, utils.ContextKeyAsync, async)
	//ctx = context.WithValue(ctx, "shard", shard)
	*r = *r.WithContext(ctx)
	return nil
})

// withTSAndSampleService resolves the samples/time-series and profile insert
// services for the tenant. Resolution goes through the same Resolve*Services
// helpers the gRPC receiver uses. Node — the fingerprint-cache key in
// IngestParsed — always comes from the time-series service, since that cache
// only gates time_series writes; profiles emit no time-series rows, so for
// them the choice is inert.
var withTSAndSampleService = WithPreRequest(func(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	dsn := ctx.Value(utils.ContextKeyDSN).(string)
	logSvcs, err := ResolveLogServices(dsn)
	if err != nil {
		return err
	}
	profileSvcs, err := ResolveProfileServices(dsn)
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, utils.ContextKeySplService, logSvcs.Spl)
	ctx = context.WithValue(ctx, utils.ContextKeyTsService, logSvcs.Ts)
	ctx = context.WithValue(ctx, utils.ContextKeyProfileService, profileSvcs.Profile)
	ctx = context.WithValue(ctx, utils.ContextKeyNode, logSvcs.Node)
	*r = *r.WithContext(ctx)
	return nil
})

// withTracesService resolves the span insert services for the tenant through
// the same ResolveTraceServices helper the gRPC receiver uses, keeping the
// two transports' Node resolution identical.
var withTracesService = WithPreRequest(func(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	dsn := ctx.Value(utils.ContextKeyDSN).(string)
	svcs, err := ResolveTraceServices(dsn)
	if err != nil {
		return fmt.Errorf("failed to get trace services: %v", err)
	}
	ctx = context.WithValue(ctx, utils.ContextKeySpanAttrsService, svcs.SpanAttrs)
	ctx = context.WithValue(ctx, utils.ContextKeySpansService, svcs.Spans)
	ctx = context.WithValue(ctx, utils.ContextKeyNode, svcs.Node)
	*r = *r.WithContext(ctx)
	return nil
})

// withMetricServices resolves the tenant's metric insert services; Node, which
// keys the metric caches in IngestParsed, is the staging service's node.
var withMetricServices = WithPreRequest(func(w http.ResponseWriter, r *http.Request) error {
	dsn := r.Context().Value(utils.ContextKeyDSN).(string)
	svcs, err := ResolveMetricServices(dsn)
	if err != nil {
		return fmt.Errorf("failed to get metric services: %v", err)
	}
	setServices(r, svcs)
	return nil
})

// withLogAndMetricServices resolves the tenant's log and metric insert
// services on one node, for a source that carries both.
var withLogAndMetricServices = WithPreRequest(func(w http.ResponseWriter, r *http.Request) error {
	dsn := r.Context().Value(utils.ContextKeyDSN).(string)
	svcs, err := ResolveLogAndMetricServices(dsn)
	if err != nil {
		return fmt.Errorf("failed to get log and metric services: %v", err)
	}
	setServices(r, svcs)
	return nil
})

// setServices puts the resolved log and metric services and Node on the
// request context; unresolved services stay nil.
func setServices(r *http.Request, svcs InsertServices) {
	ctx := r.Context()
	ctx = context.WithValue(ctx, utils.ContextKeySplService, svcs.Spl)
	ctx = context.WithValue(ctx, utils.ContextKeyTsService, svcs.Ts)
	ctx = context.WithValue(ctx, utils.ContextKeyMetricStagingService, svcs.MetricStaging)
	ctx = context.WithValue(ctx, utils.ContextKeyMetricSeriesService, svcs.MetricSeries)
	ctx = context.WithValue(ctx, utils.ContextKeyMetricMetadataService, svcs.MetricMetadata)
	ctx = context.WithValue(ctx, utils.ContextKeyMetricExemplarsService, svcs.MetricExemplars)
	ctx = context.WithValue(ctx, utils.ContextKeyNode, svcs.Node)
	*r = *r.WithContext(ctx)
}

// withResponseContentType sets the response media type. It has to be appended
// before the option that writes the status line, because WriteHeader freezes
// the header map.
func withResponseContentType(contentType string) BuildOption {
	return func(ctx *PusherCtx) *PusherCtx {
		ctx.PostRequest = append(ctx.PostRequest, func(w http.ResponseWriter, r *http.Request) error {
			w.Header().Set("Content-Type", contentType)
			return nil
		})
		return ctx
	}
}
