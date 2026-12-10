package clickhouse_transpiler

import (
	"time"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
)

// SearchPlan is a search in two statements: Ids lists the newest traces with
// their spansets, and Data reads the traces and spans in Ids' table.
type SearchPlan struct {
	Ids  IdsStatement
	Data shared.SQLRequestPlanner
	// Leaves read the leaf selectors of a search; every result span is a row
	// of one of them.
	Leaves []shared.SQLRequestPlanner
}

// Candidates plans the traces with a leaf match starting in (from, to].
func (s *SearchPlan) Candidates(from, to time.Time) shared.SQLRequestPlanner {
	return &candidatesPlanner{leaves: s.Leaves, from: from, to: to}
}

// NewestCandidate plans the latest start of a leaf match in (from, to].
func (s *SearchPlan) NewestCandidate(from, to time.Time) shared.SQLRequestPlanner {
	return &newestCandidatePlanner{leaves: s.Leaves, from: from, to: to}
}

// Check plans and renders the ids statements, returning what would fail them.
func (s *SearchPlan) Check(ctx *shared.PlannerContext) error {
	if s.Ids.Statement == nil {
		return nil
	}
	_, err := render(ctx, s.Ids.Statement)
	return err
}
