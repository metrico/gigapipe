package controller

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"time"

	"github.com/metrico/qryn/v5/writer/chwrapper"
	config "github.com/metrico/qryn/v5/writer/config"
	"github.com/metrico/qryn/v5/writer/metric"
	"github.com/metrico/qryn/v5/writer/model"
	"github.com/metrico/qryn/v5/writer/pattern/clustering"
	"github.com/metrico/qryn/v5/writer/service"
	"github.com/metrico/qryn/v5/writer/service/registry"
	"github.com/metrico/qryn/v5/writer/utils/logger"
)

var (
	InsertServiceRegistry registry.ServiceRegistry
	ClusteringService     *clustering.LogClusterer
	connFactory           chwrapper.IChClientFactory
	isCluster             bool
	patternsTable         string
)

const maxPatternInserts = 16

var (
	done chan struct{}
	// patternWork is created by Init. A nil queue means patterns are not running.
	patternWork *patternQueue
	// patternInserts limits the pattern inserts waiting for ClickHouse.
	patternInserts = make(chan struct{}, maxPatternInserts)
)

func Stop() {
	if done != nil {
		logger.Info("Stopping Pattern Controller goroutines...")
		close(done)
		done = nil
		patternWork.stop()
	}
}

// sampleLine reports whether a line takes part in pattern extraction.
// Downsampling is the share of lines kept: 1 keeps all, 0 none.
func sampleLine(downsampling float64) bool {
	if downsampling >= 1 {
		return true
	}
	return downsampling > 0 && rand.Float64() < downsampling
}

// ClusterLines hands the sampled lines to the pattern workers. It never waits:
// when the queue is full the lines are left out of the patterns and counted.
func ClusterLines(lines []string, fingerprints []uint64, timestamps []int64) {
	if InsertServiceRegistry == nil || patternWork == nil {
		return
	}
	patternWork.offer(lines, fingerprints, timestamps,
		config.Cloki.Setting.DRILLDOWN_SETTINGS.LogPatternsDownsampling)
}

// clusterJob adds the lines of one job to the clusterer.
func clusterJob(job *patternJob, toks []clustering.Token) []clustering.Token {
	for i := range job.lines {
		toks = clustering.Lex(job.lines[i].Line, toks[:0])
		job.lines[i].Tokens = toks
		ClusteringService.Add(&job.lines[i])
	}
	return toks
}

// startPatternInsert runs insert unless maxPatternInserts are already running.
// A skipped insert counts its rows as dropped.
func startPatternInsert(rows int, insert func()) bool {
	select {
	case patternInserts <- struct{}{}:
	default:
		metric.PatternSamplesDropped.Add(float64(rows))
		return false
	}
	go func() {
		defer func() { <-patternInserts }()
		insert()
	}()
	return true
}

type InitOpts struct {
	Service   registry.ServiceRegistry
	Conns     chwrapper.IChClientFactory
	IsCluster bool
}

func Init(opts InitOpts) {
	InsertServiceRegistry = opts.Service
	ClusteringService = clustering.NewLogClusterer()
	connFactory = opts.Conns
	isCluster = opts.IsCluster
	patternsTable = "patterns"
	if isCluster {
		patternsTable = "patterns_dist"
	}
	done = make(chan struct{})
	maxLineKB, queueMB := config.PatternLimits()
	patternWork = newPatternQueue(int64(queueMB)<<20, maxLineKB<<10)
	patternWork.run(max(1, runtime.GOMAXPROCS(0)/4), done)
	err := syncPatterns(time.Minute * 5)
	if err != nil {
		logger.Error("Failed to load patterns: " + err.Error())
	}
	go RunCleanup()
	go RunFlush()
	go RunSync()
}

func RunCleanup() {
	t := time.NewTicker(time.Second * 30)
	defer t.Stop()
	for {
		select {
		case <-done:
			logger.Info("Pattern Cleanup routine stopped.")
			return
		case <-t.C:
			ClusteringService.Cleanup()
		}
	}
}

func RunFlush() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-done:
			logger.Info("Pattern Flush routine stopped.")
			return
		case <-t.C:
			data := ClusteringService.Flush()
			if len(data) == 0 {
				continue
			}
			req := model.PatternsData{
				MTimestamp10m:    make([]uint32, len(data)),
				MFingerprint:     make([]uint64, len(data)),
				MTimestampS:      make([]uint32, len(data)),
				MTokens:          make([][]string, len(data)),
				MClasses:         make([][]uint32, len(data)),
				MOverallCost:     make([]uint32, len(data)),
				MGeneralizedCost: make([]uint32, len(data)),
				MSamplesCount:    make([]uint32, len(data)),
				MPatternId:       make([]uint64, len(data)),
				MIterationId:     make([]uint64, len(data)),
				// MWriterID:     make([]string, len(data)), TODO
			}
			for i, logLine := range data {
				req.MTimestamp10m[i] = logLine.TimestampS / 600
				req.MFingerprint[i] = logLine.Fingerprint
				req.MTimestampS[i] = logLine.TimestampS
				req.MOverallCost[i] = uint32(logLine.OverallCost)
				req.MGeneralizedCost[i] = uint32(logLine.GeneralizedCost)
				req.MSamplesCount[i] = uint32(logLine.Count)
				req.MPatternId[i] = logLine.PatternId
				req.MIterationId[i] = logLine.IterationId
				for _, t := range logLine.Tokens {
					req.MTokens[i] = append(req.MTokens[i], t.Value)
					req.MClasses[i] = append(req.MClasses[i], uint32(t.Type))
				}
			}
			svc, err := InsertServiceRegistry.GetPatternInsertService("")
			if err != nil {
				logger.Error("Failed to get pattern insert service: ", err)
				continue
			}
			startPatternInsert(len(data), func() {
				_, err := svc.Request(&req, service.INSERT_MODE_DEFAULT).Get()
				if err != nil {
					logger.Error("Failed to flush clustered lines: ", err)
				}
			})
		}
	}
}

func RunSync() {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-done:
			logger.Info("Pattern Sync routine stopped.")
			return
		case <-t.C:
			err := syncPatterns(time.Second * 90)
			if err != nil {
				logger.Error("Failed to sync patterns: ", err)
			}
		}
	}
}

type PatternsSynchronizer struct {
	since time.Time
}

func (p *PatternsSynchronizer) GetPatternIDs() ([][2]uint64, error) {
	conn, err := connFactory()
	if err != nil {
		return nil, err
	}
	rows, err := conn.Query(context.Background(),
		fmt.Sprintf(`SELECT pattern_id, max(iteration_id) 
FROM %s 
WHERE timestamp_10m >= ? AND timestamp_s >= ? GROUP BY pattern_id`, patternsTable),
		p.since.Unix()/600, p.since.Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var patternID uint64
	var iterationID uint64
	var res [][2]uint64
	for rows.Next() {
		err := rows.Scan(&patternID, &iterationID)
		if err != nil {
			return nil, err
		}
		res = append(res, [2]uint64{patternID, iterationID})
	}
	return res, nil
}

func (p *PatternsSynchronizer) getPatterns(patternIds []uint64,
	conn chwrapper.IChClient,
) ([]clustering.PatternInfo, error) {
	rows, err := conn.Query(context.Background(),
		fmt.Sprintf(`SELECT pattern_id, 
       max(iteration_id) as iter, 
       argMax(overall_cost, iteration_id) as over_cost, 
       argMax(generalized_cost, iteration_id) as gen_cost, 
       argMax(tokens, iteration_id) as toks,
       argMax(classes, iteration_id) as clss
FROM %s 
WHERE timestamp_10m >= ? AND timestamp_s >= ? AND pattern_id IN (?)
GROUP BY pattern_id`, patternsTable),
		p.since.Unix()/600, p.since.Unix(), patternIds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var patternID uint64
	var iterationID uint64
	var overCost, genCost uint32
	var tokens []string
	var classes []uint32
	var res []clustering.PatternInfo
	for rows.Next() {
		err = rows.Scan(&patternID, &iterationID, &overCost, &genCost, &tokens, &classes)
		if err != nil {
			return nil, err
		}
		toks := make([]clustering.Token, len(tokens))
		for i, t := range tokens {
			toks[i] = clustering.Token{
				Value: t,
				Type:  clustering.TokenType(classes[i]),
			}
		}
		res = append(res, clustering.PatternInfo{
			Id:              patternID,
			IterationId:     iterationID,
			OverallCost:     int(overCost),
			GeneralizedCost: int(genCost),
			Tokens:          toks,
		})
	}
	return res, nil
}

func (p *PatternsSynchronizer) GetPatterns(patternIds []uint64) ([]clustering.PatternInfo, error) {
	conn, err := connFactory()
	if err != nil {
		return nil, err
	}
	res := make([]clustering.PatternInfo, 0, len(patternIds))
	for i := len(patternIds); i > 0; i -= 1000 {
		start := max(0, i-1000)
		pats, err := p.getPatterns(patternIds[start:i], conn)
		if err != nil {
			return nil, err
		}
		res = append(res, pats...)
	}
	return res, nil
}

func syncPatterns(d time.Duration) error {
	since := time.Now().Add(-d)
	ps := &PatternsSynchronizer{since: since}
	return ClusteringService.SyncPatterns(ps)
}
