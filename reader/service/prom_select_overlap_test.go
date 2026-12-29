package service

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/metrico/qryn/v5/reader/model"
	"github.com/metrico/qryn/v5/reader/promql/promql_parser"
	"github.com/metrico/qryn/v5/reader/utils/fakeclickhouse"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// barrier holds every query until n have been issued, recording each issue and completion; a
// query left waiting fails.
type barrier struct {
	n      int
	mtx    sync.Mutex
	events []string
	all    chan struct{}
}

func newBarrier(n int) *barrier { return &barrier{n: n, all: make(chan struct{})} }

func (b *barrier) record(e string) {
	b.mtx.Lock()
	defer b.mtx.Unlock()
	b.events = append(b.events, e)
	if strings.HasPrefix(e, "issue ") && len(b.events) == b.n {
		close(b.all)
	}
}

func (b *barrier) wait(kind string, answer func() (fakeclickhouse.Result, error)) (fakeclickhouse.Result, error) {
	b.record("issue " + kind)
	select {
	case <-b.all:
	case <-time.After(2 * time.Second):
		return fakeclickhouse.Result{}, errors.New(kind + " was issued alone")
	}
	defer b.record("complete " + kind)
	return answer()
}

func querierOf(t *testing.T, db *fakeclickhouse.DB, expr *promql_parser.Expr) storage.Querier {
	t.Helper()
	querier, err := (&CLokiQueriable{ServiceData: model.ServiceData{Session: db}}).
		SetOidAndDB(context.Background(), expr).Querier(0, 300000)
	if err != nil {
		t.Fatal(err)
	}
	return querier
}

var rawHints = &storage.SelectHints{Start: 0, End: 300000, Step: 60000}

func nameMatcher(name string) *labels.Matcher {
	return labels.MustNewMatcher(labels.MatchEqual, "__name__", name)
}

func TestSelectReturnsBeforeItsReadsSoSelectorsOverlap(t *testing.T) {
	b := newBarrier(2)
	db := fakeclickhouse.New(func(query string) (fakeclickhouse.Result, error) {
		metric := "a"
		if strings.Contains(query, "(name = 'b')") {
			metric = "b"
		}
		if !strings.HasPrefix(query, "SELECT fingerprint, any(labels)") {
			return fakeclickhouse.Result{Columns: []string{"fingerprint", "timestamp", "value"},
				Rows: [][]driver.Value{{uint64(1), ms(60000), 1.0}}}, nil
		}
		return b.wait("series "+metric, func() (fakeclickhouse.Result, error) {
			return fakeclickhouse.Result{Columns: []string{"fingerprint", "label_set"},
				Rows: [][]driver.Value{{uint64(1), map[string]string{"__name__": metric}}}}, nil
		})
	})
	querier := querierOf(t, db, parse(t, "a / b"))
	first := querier.Select(context.Background(), false, rawHints, nameMatcher("a"))
	second := querier.Select(context.Background(), false, rawHints, nameMatcher("b"))
	for name, set := range map[string]storage.SeriesSet{"a": first, "b": second} {
		if !set.Next() || set.At().Labels().String() != `{__name__="`+name+`"}` {
			t.Fatalf("%s: want its one series, err = %v", name, set.Err())
		}
		if set.Next() || set.Err() != nil {
			t.Fatalf("%s: err = %v", name, set.Err())
		}
	}
}

func TestCloseCancelsTheReadsOfASetNeverRead(t *testing.T) {
	issued, cancelled := make(chan struct{}, 2), make(chan struct{}, 2)
	db := fakeclickhouse.NewWithContext(func(ctx context.Context, query string) (fakeclickhouse.Result, error) {
		issued <- struct{}{}
		select {
		case <-ctx.Done():
			cancelled <- struct{}{}
			return fakeclickhouse.Result{}, ctx.Err()
		case <-time.After(5 * time.Second):
			return fakeclickhouse.Result{}, errors.New("not cancelled")
		}
	})
	querier := querierOf(t, db, parse(t, "x"))
	querier.Select(context.Background(), true, rawHints, nameMatcher("x"))
	<-issued
	if err := querier.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("Close left the read running")
	}
}
