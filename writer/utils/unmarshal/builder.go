package unmarshal

import (
	"context"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"strconv"
	"time"
	"unsafe"

	"github.com/go-faster/city"
	"github.com/metrico/qryn/v5/writer/model"
	"github.com/metrico/qryn/v5/writer/utils"
	"github.com/metrico/qryn/v5/writer/utils/logger"
	"github.com/metrico/qryn/v5/writer/utils/metadata"
	"github.com/metrico/qryn/v5/writer/utils/numbercache"
	"google.golang.org/protobuf/proto"
)

// OrgChecker defines the interface for checking fingerprints.
type OrgChecker interface {
	IsFPAllowed(fp uint64) bool
	IsSus() bool
}

type OrgCheckerFactory interface {
	CreateOrgChecker() OrgChecker
}

type onEntriesHandler func(labels [][]string, timestampsNS []int64, message []string) error

type onProfileHandler func(timestampNs uint64,
	Type string,
	serviceName string,
	samplesTypesUnits []model.StrStr, periodType string,
	periodUnit string, tags []model.StrStr,
	durationNs uint64, payloadType string, payload []byte,
	valuersAgg []model.ValuesAgg,
	tree []model.TreeRootStructure, functions []model.Function) error

type onSpanHandler func(traceId []byte, spanId []byte, timestampNs int64, durationNs int64,
	parentId string, name string, serviceName string, payload []byte, key []string, val []string) error

type ParsingFunction func(ctx context.Context, body io.Reader,
	fpCache numbercache.ICache[uint64]) chan *model.ParserResponse

type ParserCtx struct {
	bodyReader io.Reader
	bodyBuffer []byte
	bodyObject any
	fpCache    numbercache.ICache[uint64]
	ctx        context.Context
	ctxMap     map[utils.ContextKey]string
}

type parserFn func(ctx *ParserCtx) error

// Decode (on the three parser interfaces below) drives one parser: it takes
// whatever the ParserCtx holds and emits gigapipe insert-model rows through the
// registered on* handler. The name is historical and slightly overloaded — what
// it does depends on how the ParserCtx was populated:
//
//   - Body-parsing decoders (zipkin, datadog, influx, and the HTTP OTLP path)
//     read raw bytes from the ctx (bodyReader/bodyBuffer) and DO parse the wire
//     format before converting to rows.
//   - Pre-decoded decoders (the gRPC OTLP path, via withPreParsedBody) receive
//     an ALREADY-decoded object in ctx.bodyObject and do NOT re-parse any wire
//     bytes — Decode here is purely the OTLP-structure -> insert-row transform.
//
// So "Decode" over an already-decoded proto is not redundant: it is the
// structure-to-storage-model conversion, which must run regardless of transport.
type iLogsParser interface {
	Decode() error
	SetOnEntries(h onEntriesHandler)
}

type iProfilesParser interface {
	Decode() error
	SetOnProfile(h onProfileHandler)
}
type iSpansParser interface {
	Decode() error
	SetOnEntry(h onSpanHandler)
}

type parserBuilder struct {
	PreParse      []parserFn
	LogsParser    func(ctx *ParserCtx) iLogsParser
	ProfileParser func(ctx *ParserCtx) iProfilesParser
	SpansParser   func(ctx *ParserCtx) iSpansParser
	MetricsParser func(ctx *ParserCtx) iMetricsParser
	payloadType   int8
}

type parserDoer struct {
	PreParse      []parserFn
	LogsParser    iLogsParser
	SpansParser   iSpansParser
	ProfileParser iProfilesParser
	MetricsParser iMetricsParser
	ctx           *ParserCtx
	ttlDays       uint16

	res         chan *model.ParserResponse
	tsSpl       *timeSeriesAndSamples
	size        int
	payloadType int8
	profile     *model.ProfileData
	spans       *model.TempoSamples
	attrs       *model.TempoTag
	metrics     *metricBatch
}

func (p *parserDoer) Do() chan *model.ParserResponse {
	p.res = make(chan *model.ParserResponse)
	for _, fn := range p.PreParse {
		err := fn(p.ctx)
		if err != nil {
			p.fail(err)
			return p.res
		}
	}

	if p.LogsParser != nil {
		p.doParseLogs()
	} else if p.SpansParser != nil {
		p.doParseSpans()
	} else if p.ProfileParser != nil {
		p.doParseProfile()
	} else if p.MetricsParser != nil {
		p.doParseMetrics()
	}

	return p.res
}

// fail reports err as the parser's only response.
func (p *parserDoer) fail(err error) {
	go func() {
		p.res <- &model.ParserResponse{Error: err}
		close(p.res)
	}()
}

func (p *parserDoer) doParseProfile() {
	parser := p.ProfileParser

	parser.SetOnProfile(p.onProfile)
	p.size = 0
	p.resetProfile()

	go func() {
		defer p.tamePanic()
		err := parser.Decode()
		if err != nil {
			p.res <- &model.ParserResponse{Error: err}
			close(p.res)
			return
		}
		close(p.res)
	}()
}

func (p *parserDoer) resetProfile() {
	p.profile = &model.ProfileData{}
}

func (p *parserDoer) doParseLogs() {
	parser := p.LogsParser
	meta := ""
	_meta := p.ctx.ctx.Value(utils.ContextKeyMeta)
	if _meta != nil {
		meta = _meta.(string)
	}

	p.ttlDays = 0
	ttlDays := p.ctx.ctx.Value(utils.ContextKeyTTLDays)
	if ttlDays != nil {
		p.ttlDays = ttlDays.(uint16)
	}

	p.tsSpl = newTimeSeriesAndSamples(p.res, meta)

	parser.SetOnEntries(p.onEntries)
	p.tsSpl.reset()
	if sink, ok := parser.(iMetricSink); ok {
		p.initMetricsLazily(sink)
	}

	go func() {
		defer p.tamePanic()
		err := parser.Decode()
		if err != nil {
			p.res <- &model.ParserResponse{Error: err}
			close(p.res)
			return
		}
		p.tsSpl.flush()
		p.tsSpl.reset()
		if p.metrics != nil {
			p.metrics.flush()
		}
		close(p.res)
	}()
}

func (p *parserDoer) doParseSpans() {
	parser := p.SpansParser
	parser.SetOnEntry(p.onSpan)

	p.size = 0
	p.resetSpans()

	go func() {
		defer p.tamePanic()
		err := parser.Decode()
		if err != nil {
			p.res <- &model.ParserResponse{Error: err}
			close(p.res)
			return
		}
		p.res <- &model.ParserResponse{
			SpansRequest:      p.spans,
			SpansAttrsRequest: p.attrs,
		}
		close(p.res)
	}()
}

func (p *parserDoer) tamePanic() {
	if err := recover(); err != nil {
		logger.Error(err, " stack:", string(debug.Stack()))
		p.res <- &model.ParserResponse{Error: fmt.Errorf("panic: %v", err)}
		close(p.res)
		recover()
	}
}

func (p *parserDoer) resetSpans() {
	p.spans = &model.TempoSamples{}
	p.attrs = &model.TempoTag{}
}

func (p *parserDoer) onProfile(timestampNs uint64,
	Type string,
	serviceName string,
	samplesTypesUnits []model.StrStr, periodType string,
	periodUnit string, tags []model.StrStr,
	durationNs uint64, payloadType string, payload []byte,
	valuersAgg []model.ValuesAgg, tree []model.TreeRootStructure, functions []model.Function,
) error {
	p.profile.TimestampNs = append(p.profile.TimestampNs, timestampNs)
	p.profile.Ptype = append(p.profile.Ptype, Type)
	p.profile.ServiceName = append(p.profile.ServiceName, serviceName)
	p.profile.PeriodType = append(p.profile.PeriodType, periodType)
	p.profile.PeriodUnit = append(p.profile.PeriodUnit, periodUnit)
	p.profile.DurationNs = append(p.profile.DurationNs, durationNs)
	p.profile.PayloadType = append(p.profile.PayloadType, payloadType)
	p.profile.Payload = append(p.profile.Payload, payload)
	p.profile.SamplesTypesUnits = samplesTypesUnits
	p.profile.Tags = tags
	p.profile.ValuesAgg = valuersAgg
	p.profile.Function = functions
	p.profile.Tree = tree

	p.profile.Size = p.calculateProfileSize()

	p.res <- &model.ParserResponse{
		ProfileRequest: p.profile,
	}
	p.resetProfile()

	return nil
}

func (p *parserDoer) calculateProfileSize() int {
	size := 0

	// Add sizes for all slices
	size += 8 // timestampNs (uint64)
	size += len(p.profile.Ptype)
	size += len(p.profile.ServiceName)
	size += len(p.profile.PeriodType)
	size += len(p.profile.PeriodUnit)
	size += 8 // durationNs (uint64)
	size += len(p.profile.PayloadType)
	size += len(p.profile.Payload)

	// Calculate size for slices of struct arrays
	for _, st := range p.profile.SamplesTypesUnits {
		size += len(st.Str1) + len(st.Str2)
	}
	for _, tag := range p.profile.Tags {
		size += len(tag.Str2) + len(tag.Str1)
	}

	// Accumulate the size
	return size
}

var serviceNameCandidates = map[string]bool{
	"service":                true,
	"app":                    true,
	"application":            true,
	"app_name":               true,
	"name":                   true,
	"app_kubernetes_io_name": true,
	"container":              true,
	"container_name":         true,
	"k8s_container_name":     true,
	"component":              true,
	"workload":               true,
	"job":                    true,
	"k8s_job_name":           true,
}

func (p *parserDoer) discoverServiceName(labels *[][]string) {
	serviceNameExists := false
	serviceName := "unknown"
	for _, l := range *labels {
		if l[0] == "service_name" {
			serviceNameExists = true
			serviceName = ""
			break
		}
		if serviceNameCandidates[l[0]] {
			serviceName = l[1]
		}
	}
	if !serviceNameExists && serviceName != "" {
		*labels = append(*labels, []string{"service_name", serviceName})
	}
}

// stripSpecialLabels drops the __metric_*__ labels and, while ttlDays is 0 or
// stripAllTTL is set, the __ttl_days__ label, taking ttlDays from it. It
// returns the kept labels and ttlDays.
func stripSpecialLabels(labels [][]string, ttlDays uint16, stripAllTTL bool) ([][]string, uint16) {
	filtered := make([][]string, 0, len(labels)+1)
	for _, label := range labels {
		if label[0] == "__ttl_days__" && (ttlDays == 0 || stripAllTTL) {
			if ttl, err := strconv.ParseInt(label[1], 10, 16); err == nil {
				ttlDays = uint16(ttl)
			}
			continue
		}
		if metadata.IsMetadataLabel(label[0]) {
			continue
		}
		filtered = append(filtered, label)
	}
	return filtered, ttlDays
}

// onEntries is the log entry point: every row it produces is typed
// SAMPLE_TYPE_LOG with value 0.
func (p *parserDoer) onEntries(labels [][]string, timestampsNS []int64, message []string) error {
	// Extract metadata from labels
	metricMetadata := metadata.ExtractMetadataFromLabels(labels)

	filtered, ttlDays := stripSpecialLabels(labels, p.ttlDays, false)

	p.discoverServiceName(&filtered)

	dates := map[time.Time]bool{}
	fp := fingerprintLabels(filtered)

	p.tsSpl.spl.MMessage = append(p.tsSpl.spl.MMessage, message...)
	p.tsSpl.spl.MValue = append(p.tsSpl.spl.MValue, make([]float64, len(timestampsNS))...)
	p.tsSpl.spl.MTimestampNS = append(p.tsSpl.spl.MTimestampNS, timestampsNS...)
	p.tsSpl.spl.MFingerprint = append(p.tsSpl.spl.MFingerprint, slices.Repeat([]uint64{fp}, len(timestampsNS))...)
	p.tsSpl.spl.MTTLDays = append(p.tsSpl.spl.MTTLDays, slices.Repeat([]uint16{ttlDays}, len(timestampsNS))...)
	p.tsSpl.spl.MType = append(p.tsSpl.spl.MType, slices.Repeat([]uint8{model.SAMPLE_TYPE_LOG}, len(timestampsNS))...)

	for i, tsns := range timestampsNS {
		dates[utcDay(tsns)] = true
		p.tsSpl.spl.Size += len(message[i]) + 26
	}

	// Convert metadata to JSON if present
	metadataJSON, err := metricMetadata.ToJSON()
	if err != nil {
		return fmt.Errorf("failed to convert metadata to JSON: %w", err)
	}

	for d := range dates {
		if maybeAddFp(d, fp, p.ctx.fpCache) {
			_labels := encodeLabels(filtered)
			p.tsSpl.ts.MDate = append(p.tsSpl.ts.MDate, d)
			p.tsSpl.ts.MLabels = append(p.tsSpl.ts.MLabels, _labels)
			p.tsSpl.ts.MFingerprint = append(p.tsSpl.ts.MFingerprint, fp)
			p.tsSpl.ts.MType = append(p.tsSpl.ts.MType, model.SAMPLE_TYPE_LOG)
			p.tsSpl.ts.MTTLDays = append(p.tsSpl.ts.MTTLDays, ttlDays)
			p.tsSpl.ts.MMetadata = append(p.tsSpl.ts.MMetadata, metadataJSON)
			p.tsSpl.ts.Size += 14 + len(_labels) + len(metadataJSON)
		}
	}

	if p.tsSpl.spl.Size+p.tsSpl.ts.Size > 1*1024*1024 {
		p.tsSpl.flush()
		p.tsSpl.reset()
	}

	return nil
}

func (p *parserDoer) onSpan(traceId []byte, spanId []byte, timestampNs int64, durationNs int64,
	parentId string, name string, serviceName string, payload []byte, key []string, val []string,
) error {
	p.spans.MTraceId = append(p.spans.MTraceId, traceId)
	p.spans.MSpanId = append(p.spans.MSpanId, spanId)
	p.spans.MTimestampNs = append(p.spans.MTimestampNs, timestampNs)
	p.spans.MDurationNs = append(p.spans.MDurationNs, durationNs)
	p.spans.MParentId = append(p.spans.MParentId, parentId)
	p.spans.MName = append(p.spans.MName, name)
	p.spans.MServiceName = append(p.spans.MServiceName, serviceName)
	p.spans.MPayloadType = append(p.spans.MPayloadType, p.payloadType)
	p.spans.MPayload = append(p.spans.MPayload, payload)

	p.spans.Size += 49 + len(parentId) + len(name) + len(serviceName) + len(payload)

	for i, k := range key {
		p.attrs.MTraceId = append(p.attrs.MTraceId, traceId)
		p.attrs.MSpanId = append(p.attrs.MSpanId, spanId)
		p.attrs.MTimestampNs = append(p.attrs.MTimestampNs, timestampNs)
		p.attrs.MDurationNs = append(p.attrs.MDurationNs, durationNs)
		p.attrs.MKey = append(p.attrs.MKey, k)
		p.attrs.MVal = append(p.attrs.MVal, val[i])
		p.attrs.MDate = append(p.attrs.MDate, utcDay(timestampNs))
		p.attrs.Size += 40 + len(k) + len(val[i])
	}

	if p.attrs.Size+p.spans.Size > 1*1024*1024 {
		p.res <- &model.ParserResponse{
			SpansRequest:      p.spans,
			SpansAttrsRequest: p.attrs,
		}
		p.resetSpans()
	}

	return nil
}

type buildOption func(builder *parserBuilder) *parserBuilder

func Build(options ...buildOption) ParsingFunction {
	builder := &parserBuilder{}
	for _, o := range options {
		builder = o(builder)
	}
	return func(ctx context.Context, body io.Reader, fpCache numbercache.ICache[uint64]) chan *model.ParserResponse {
		doer := &parserDoer{
			ctx: &ParserCtx{
				bodyReader: body,
				fpCache:    fpCache,
				ctx:        ctx,
				ctxMap:     map[utils.ContextKey]string{},
			},
			PreParse:    builder.PreParse,
			payloadType: builder.payloadType,
		}
		if builder.LogsParser != nil {
			doer.LogsParser = builder.LogsParser(doer.ctx)
		} else if builder.SpansParser != nil {
			doer.SpansParser = builder.SpansParser(doer.ctx)
		} else if builder.MetricsParser != nil {
			doer.MetricsParser = builder.MetricsParser(doer.ctx)
		} else {
			doer.ProfileParser = builder.ProfileParser(doer.ctx)
		}
		return doer.Do()
	}
}

func withProfileParser(fn func(ctx *ParserCtx) iProfilesParser) buildOption {
	return func(builder *parserBuilder) *parserBuilder {
		builder.ProfileParser = fn
		return builder
	}
}

func withLogsParser(fn func(ctx *ParserCtx) iLogsParser) buildOption {
	return func(builder *parserBuilder) *parserBuilder {
		builder.LogsParser = fn
		return builder
	}
}

func withSpansParser(fn func(ctx *ParserCtx) iSpansParser) buildOption {
	return func(builder *parserBuilder) *parserBuilder {
		builder.SpansParser = fn
		return builder
	}
}

func withStringValueFromCtx(key utils.ContextKey) buildOption {
	return func(builder *parserBuilder) *parserBuilder {
		builder.PreParse = append(builder.PreParse, func(ctx *ParserCtx) error {
			res := ctx.ctx.Value(key)
			if res != nil {
				ctx.ctxMap[key] = res.(string)
			}
			return nil
		})
		return builder
	}
}

var withBufferedBody buildOption = func(builder *parserBuilder) *parserBuilder {
	builder.PreParse = append(builder.PreParse, func(ctx *ParserCtx) error {
		var err error
		ctx.bodyBuffer, err = io.ReadAll(ctx.bodyReader)
		if err != nil {
			return err
		}
		ctx.bodyReader = nil
		return nil
	})
	return builder
}

func withParsedBody(fn func() proto.Message) buildOption {
	return func(builder *parserBuilder) *parserBuilder {
		builder.PreParse = append(builder.PreParse, func(ctx *ParserCtx) error {
			obj := fn()
			err := proto.Unmarshal(ctx.bodyBuffer, obj)
			if err != nil {
				return err
			}
			ctx.bodyObject = obj
			return nil
		})
		return builder
	}
}

// withPreParsedBody injects an already-decoded proto object as the body,
// bypassing body buffering and proto.Unmarshal. Used by the gRPC receiver,
// where the framework has already decoded the wire bytes.
func withPreParsedBody(obj any) buildOption {
	return func(builder *parserBuilder) *parserBuilder {
		builder.PreParse = append(builder.PreParse, func(ctx *ParserCtx) error {
			ctx.bodyObject = obj
			return nil
		})
		return builder
	}
}

func withPayloadType(tp int8) buildOption {
	return func(builder *parserBuilder) *parserBuilder {
		builder.payloadType = tp
		return builder
	}
}

func maybeAddFp(date time.Time, fp uint64, fpCache numbercache.ICache[uint64]) bool {
	dateTS := date.Unix()
	var bs [16]byte
	copy(bs[0:8], unsafe.Slice((*byte)(unsafe.Pointer(&dateTS)), 16))
	copy(bs[8:16], unsafe.Slice((*byte)(unsafe.Pointer(&fp)), 16))
	_fp := city.CH64(bs[:])
	return !fpCache.CheckAndSet(_fp)
}

// utcDay returns the UTC midnight of the day holding tsNs.
func utcDay(tsNs int64) time.Time {
	return time.Unix(tsNs/1000000000, 0).UTC().Truncate(24 * time.Hour)
}
