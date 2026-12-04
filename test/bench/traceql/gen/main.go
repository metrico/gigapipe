// Command gen loads a seeded synthetic trace dataset for the TraceQL benchmark.
// Same seed, trace count and window give the same spans relative to -end.
package main

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	resv1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

type call struct {
	to   string
	p    float64
	db   string // db.system when the callee is a database
	dbOp []string
}

var graph = map[string][]call{
	"frontend":        {{to: "checkout", p: 0.3}, {to: "cart", p: 0.6}, {to: "product-catalog", p: 0.9}, {to: "recommendation", p: 0.5}, {to: "ad", p: 0.5}, {to: "currency", p: 0.7}},
	"checkout":        {{to: "cart", p: 1}, {to: "payment", p: 1}, {to: "shipping", p: 1}, {to: "email", p: 0.9}, {to: "currency", p: 0.8}, {to: "orders-db", p: 1, db: "postgresql", dbOp: []string{"INSERT", "SELECT"}}},
	"cart":            {{to: "cart-cache", p: 1, db: "redis", dbOp: []string{"GET", "SET", "HGET"}}},
	"product-catalog": {{to: "catalog-db", p: 1, db: "postgresql", dbOp: []string{"SELECT"}}},
	"recommendation":  {{to: "product-catalog", p: 1}},
	"payment":         {{to: "payments-db", p: 1, db: "postgresql", dbOp: []string{"INSERT", "UPDATE", "SELECT"}}},
	"shipping":        {{to: "quote", p: 1}},
	"ad":              {},
	"currency":        {},
	"email":           {},
	"quote":           {},
}

var routes = map[string][]string{
	"frontend":        {"/", "/cart", "/checkout", "/product/%d", "/api/recommendations", "/api/ads", "/api/currency"},
	"checkout":        {"/oteldemo.CheckoutService/PlaceOrder"},
	"cart":            {"/oteldemo.CartService/GetCart", "/oteldemo.CartService/AddItem"},
	"product-catalog": {"/oteldemo.ProductCatalogService/GetProduct", "/oteldemo.ProductCatalogService/ListProducts"},
	"recommendation":  {"/oteldemo.RecommendationService/ListRecommendations"},
	"payment":         {"/oteldemo.PaymentService/Charge"},
	"shipping":        {"/oteldemo.ShippingService/GetQuote", "/oteldemo.ShippingService/ShipOrder"},
	"ad":              {"/oteldemo.AdService/GetAds"},
	"currency":        {"/oteldemo.CurrencyService/Convert"},
	"email":           {"/oteldemo.EmailService/SendOrderConfirmation"},
	"quote":           {"/getquote"},
}

func sattr(k, v string) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: k, Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: v}}}
}
func iattr(k string, v int64) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: k, Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: v}}}
}

type gen struct {
	r     *rand.Rand
	tid   []byte
	spans map[string][]*tracev1.Span
	n     int
}

func (g *gen) id() []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, g.r.Uint64()|1)
	return b
}

// durNs draws a log-normal duration around med, with a 1% slow tail.
func (g *gen) durNs(med float64) int64 {
	d := med * math.Exp(g.r.NormFloat64()*0.6)
	if g.r.Float64() < 0.01 {
		d *= 20 + g.r.Float64()*40
	}
	return int64(d)
}

func (g *gen) add(svc string, s *tracev1.Span) {
	g.spans[svc] = append(g.spans[svc], s)
	g.n++
}

// server emits svc's server span under parent and its calls; returns whether it failed.
func (g *gen) server(svc string, parent []byte, start, dur int64, depth int) bool {
	rts := routes[svc]
	route := rts[g.r.Intn(len(rts))]
	if svc == "frontend" && route == "/product/%d" {
		route = fmt.Sprintf(route, g.r.Intn(40))
	}
	s := &tracev1.Span{TraceId: g.tid, SpanId: g.id(), ParentSpanId: parent, Name: route,
		Kind: tracev1.Span_SPAN_KIND_SERVER, StartTimeUnixNano: uint64(start), EndTimeUnixNano: uint64(start + dur)}
	failed := g.r.Float64() < 0.01
	t := start + dur/20
	for _, c := range graph[svc] {
		if depth > 8 || g.r.Float64() > c.p {
			continue
		}
		cd := g.durNs(float64(dur) / 4)
		if cd > dur-(t-start) {
			cd = dur - (t - start)
		}
		if cd <= 0 {
			break
		}
		cs := &tracev1.Span{TraceId: g.tid, SpanId: g.id(), ParentSpanId: s.SpanId,
			Kind: tracev1.Span_SPAN_KIND_CLIENT, StartTimeUnixNano: uint64(t), EndTimeUnixNano: uint64(t + cd)}
		if c.db != "" {
			op := c.dbOp[g.r.Intn(len(c.dbOp))]
			cs.Name = op + " " + c.to
			cs.Attributes = []*commonv1.KeyValue{sattr("db.system", c.db), sattr("db.operation", op), sattr("db.name", c.to)}
			if g.r.Float64() < 0.005 {
				cs.Status = &tracev1.Status{Code: tracev1.Status_STATUS_CODE_ERROR}
				failed = true
			}
		} else {
			cs.Name = routes[c.to][0]
			cs.Attributes = []*commonv1.KeyValue{sattr("rpc.service", c.to), sattr("server.address", c.to)}
			if g.server(c.to, cs.SpanId, t+cd/50, cd-cd/25, depth+1) {
				cs.Status = &tracev1.Status{Code: tracev1.Status_STATUS_CODE_ERROR}
				failed = true
			}
		}
		g.add(svc, cs)
		t += cd / 2
	}
	code := int64(200)
	if failed {
		code = 500
		s.Status = &tracev1.Status{Code: tracev1.Status_STATUS_CODE_ERROR}
	}
	s.Attributes = []*commonv1.KeyValue{sattr("http.method", []string{"GET", "GET", "GET", "POST"}[g.r.Intn(4)]),
		sattr("http.url", "http://"+svc+route), sattr("http.route", route), iattr("http.status_code", code)}
	g.add(svc, s)
	return failed
}

func main() {
	seed := flag.Int64("seed", 42, "")
	traces := flag.Int("traces", 300000, "")
	end := flag.Int64("end", 0, "window end, unix seconds")
	window := flag.Duration("window", 24*time.Hour, "")
	url := flag.String("url", "http://a:b@localhost:3102/v1/traces", "")
	batch := flag.Int("batch", 500, "traces per request")
	workers := flag.Int("workers", 6, "")
	flag.Parse()
	if *end == 0 {
		fmt.Fprintln(os.Stderr, "-end is required")
		os.Exit(2)
	}
	r := rand.New(rand.NewSource(*seed))
	endNs := *end * 1e9
	winNs := window.Nanoseconds()
	reqs := make(chan []byte, *workers*2)
	var wg sync.WaitGroup
	var sent, fails atomic.Int64
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for body := range reqs {
				for try := 0; ; try++ {
					resp, err := http.Post(*url, "application/x-protobuf", bytes.NewReader(body))
					if err == nil && resp.StatusCode < 300 {
						resp.Body.Close()
						break
					}
					if resp != nil {
						resp.Body.Close()
					}
					if try == 5 {
						fails.Add(1)
						break
					}
					time.Sleep(time.Second)
				}
				sent.Add(1)
			}
		}()
	}
	total := 0
	var root = map[string][]*tracev1.Span{}
	flush := func() {
		td := &tracev1.TracesData{}
		for svc, ss := range root {
			td.ResourceSpans = append(td.ResourceSpans, &tracev1.ResourceSpans{
				Resource:   &resv1.Resource{Attributes: []*commonv1.KeyValue{sattr("service.name", svc), sattr("deployment.environment", "bench")}},
				ScopeSpans: []*tracev1.ScopeSpans{{Spans: ss}},
			})
		}
		b, err := proto.Marshal(td)
		if err != nil {
			panic(err)
		}
		reqs <- b
		root = map[string][]*tracev1.Span{}
	}
	for i := 0; i < *traces; i++ {
		tid := make([]byte, 16)
		r.Read(tid)
		g := &gen{r: r, tid: tid, spans: root}
		start := endNs - winNs + r.Int63n(winNs-int64(10*time.Second))
		g.server("frontend", nil, start, g.durNs(float64(150*time.Millisecond)), 0)
		total += g.n
		if (i+1)%*batch == 0 {
			flush()
		}
	}
	flush()
	close(reqs)
	wg.Wait()
	fmt.Printf("traces=%d spans=%d requests=%d failed=%d\n", *traces, total, sent.Load(), fails.Load())
	if fails.Load() > 0 {
		os.Exit(1)
	}
}
