package unmarshal

import (
	"context"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	clcwriter "github.com/metrico/cloki-config/config/writer"
	"github.com/metrico/qryn/v5/writer/model"
)

// Each stored date must be the UTC date of the row's timestamp, whatever time.Local is.
func TestStoredDateIsUTCDate(t *testing.T) {
	useFingerprintType(t, clcwriter.FINGERPRINT_CityHash)
	// 2026-03-10 23:30 UTC and 00:30 UTC on the next day.
	stamps := []int64{1773185400, 1773189000}
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })
	for _, zone := range []string{"America/Los_Angeles", "Asia/Tokyo"} {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		time.Local = loc
		for _, s := range stamps {
			want := proto.ToDate(time.Unix(s, 0).UTC())

			p := &parserDoer{ctx: &ParserCtx{fpCache: newTestNumberCache(), ctx: context.Background()},
				res: make(chan *model.ParserResponse, 10)}
			p.tsSpl = newTimeSeriesAndSamples(p.res, "")
			p.tsSpl.reset()
			if err := p.onEntries([][]string{{"job", "a"}}, []int64{s * 1e9}, []string{"x"}); err != nil {
				t.Fatal(err)
			}
			if got := proto.ToDate(p.tsSpl.ts.MDate[0]); got != want {
				t.Errorf("%s time_series ts=%d: date %s, want %s", zone, s, got, want)
			}

			p.resetSpans()
			if err := p.onSpan([]byte("t"), []byte("s"), s*1e9, 1, "", "n", "svc", nil, []string{"k"}, []string{"v"}); err != nil {
				t.Fatal(err)
			}
			if got := proto.ToDate(p.attrs.MDate[0]); got != want {
				t.Errorf("%s traces attrs ts=%d: date %s, want %s", zone, s, got, want)
			}
		}
	}
}
