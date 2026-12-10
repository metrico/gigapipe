package clickhouse_transpiler

import (
	"errors"
	"fmt"
	"strings"

	"github.com/metrico/qryn/v5/reader/logql/logql_transpiler/shared"
	traceql_ir "github.com/metrico/qryn/v5/reader/traceql/traceql_ir"
	"github.com/metrico/qryn/v5/reader/traceql/traceqlconfig"
	dbversion "github.com/metrico/qryn/v5/reader/utils/dbVersion"
	sql "github.com/metrico/qryn/v5/reader/utils/sql_select"
)

var errStructuralVersion = errors.New(
	"TraceQL structural operators need ClickHouse 24.9 or newer")

// zeroSpanID is the parent of a root span.
const zeroSpanID = "toFixedString('', 8)"

// unresolvedRow is a node's last jump row whose chain has no known end:
// a parent cycle or a chain deeper than the round limit.
const unresolvedRow = "anc != " + zeroSpanID

// spanResult is which spans a structural operator returns.
type spanResult int

const (
	// resultRHS returns the matched RHS spans.
	resultRHS spanResult = iota
	// resultUnion returns the matched RHS and LHS spans.
	resultUnion
	// resultNot returns the RHS spans without a match.
	resultNot
)

// cond is the SQL condition on a row of the given side (1 for LHS, 2 for RHS)
// that keeps it, given the conditions that an RHS and an LHS row matched.
func (r spanResult) cond(rhsMatched, lhsMatched string) string {
	switch r {
	case resultUnion:
		return fmt.Sprintf("(side = 2 AND %s) OR (side = 1 AND %s)", rhsMatched, lhsMatched)
	case resultNot:
		return fmt.Sprintf("side = 2 AND NOT (%s)", rhsMatched)
	}
	return fmt.Sprintf("side = 2 AND %s", rhsMatched)
}

// operandSide is an operand of a structural operator.
type operandSide int

const (
	sideNone operandSide = 0
	// sideLHS and sideRHS are the values of the side column of their rows.
	sideLHS operandSide = 1
	sideRHS operandSide = 2
)

// timestamps is the treeNodes column of the side's row timestamps.
func (k operandSide) timestamps() string {
	if k == sideLHS {
		return "lhs_ts"
	}
	return "rhs_ts"
}

// keepCond widens cond to every row of side keep.
func keepCond(keep operandSide, cond string) string {
	if keep == sideNone {
		return cond
	}
	return fmt.Sprintf("(%s) OR side = %d", cond, keep)
}

// hopKey is the operandRows column a span is related by.
type hopKey string

const (
	keySpan   hopKey = "span_id"
	keyParent hopKey = "parent"
)

// oneHop relates a LHS and a RHS span with equal keys; siblings must differ.
type oneHop struct {
	lhsKey, rhsKey hopKey
	sibling        bool
	result         spanResult
}

var oneHopOps = map[traceql_ir.SpansetOperator]oneHop{
	traceql_ir.OpChild:        {lhsKey: keySpan, rhsKey: keyParent, result: resultRHS},
	traceql_ir.OpParent:       {lhsKey: keyParent, rhsKey: keySpan, result: resultRHS},
	traceql_ir.OpSibling:      {lhsKey: keyParent, rhsKey: keyParent, sibling: true, result: resultRHS},
	traceql_ir.OpNotChild:     {lhsKey: keySpan, rhsKey: keyParent, result: resultNot},
	traceql_ir.OpNotParent:    {lhsKey: keyParent, rhsKey: keySpan, result: resultNot},
	traceql_ir.OpNotSibling:   {lhsKey: keyParent, rhsKey: keyParent, sibling: true, result: resultNot},
	traceql_ir.OpUnionChild:   {lhsKey: keySpan, rhsKey: keyParent, result: resultUnion},
	traceql_ir.OpUnionParent:  {lhsKey: keyParent, rhsKey: keySpan, result: resultUnion},
	traceql_ir.OpUnionSibling: {lhsKey: keyParent, rhsKey: keyParent, sibling: true, result: resultUnion},
}

// StructuralQueryPlanner runs Main, a plan with structural operators, on
// servers that support them, with the analyzer they need.
type StructuralQueryPlanner struct {
	Main shared.SQLRequestPlanner
}

func (s *StructuralQueryPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	if !ctx.VersionInfo.HasCapability(dbversion.CapStructuralQueries) {
		return nil, errStructuralVersion
	}
	main, err := s.Main.Process(ctx)
	if err != nil {
		return nil, err
	}
	return main.SetSetting("enable_analyzer", "1"), nil
}

// structuralOp is a structural operator over the span rows of LHS and RHS.
type structuralOp struct {
	Op     traceql_ir.SpansetOperator
	LHS    shared.SQLRequestPlanner
	RHS    shared.SQLRequestPlanner
	Prefix string
	// Keep is an operand whose every row the planner also returns.
	Keep operandSide
}

func (s *structuralOp) keep(side operandSide) { s.Keep = side }

// OneHopPlanner relates the span rows of LHS and RHS by parent or sibling.
// Only spans that reach a root relate.
type OneHopPlanner struct {
	structuralOp
}

func (o *OneHopPlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	rel, ok := oneHopOps[o.Op]
	if !ok {
		return nil, fmt.Errorf("%s is not a one-hop operator", o.Op)
	}
	alias := o.Prefix + "hop"
	lhs, rhs, err := processSides(ctx, o.LHS, o.RHS, alias)
	if err != nil {
		return nil, err
	}
	ctes, rows := operandRows(ctx, alias, lhs, rhs, ancestryFlags{})
	keyed := sql.NewWith(sql.NewSelect().
		Select(append(spanRowCols(),
			sql.NewSimpleCol("side", "side"),
			sql.NewSimpleCol("reachable", "reachable"),
			sql.NewSimpleCol(fmt.Sprintf("if(side = %d, %s, %s)", sideLHS, rel.lhsKey, rel.rhsKey), "key"))...).
		From(sql.NewWithRef(rows)),
		alias+"_keyed")

	// lhs_n and rhs_n count each side's spans per key; self_* discount the span.
	group := "PARTITION BY trace_id, reachable, key"
	cols := append(spanRowCols(),
		sql.NewSimpleCol("side", "side"),
		sql.NewSimpleCol("reachable", "reachable"),
		sql.NewSimpleCol(fmt.Sprintf("countIf(side = 1) OVER (%s)", group), "lhs_n"),
		sql.NewSimpleCol(fmt.Sprintf("countIf(side = 2) OVER (%s)", group), "rhs_n"))
	selfLHS, selfRHS := "0", "0"
	if rel.sibling {
		cols = append(cols,
			sql.NewSimpleCol("max(side = 1) OVER (PARTITION BY trace_id, span_id)", "self_lhs"),
			sql.NewSimpleCol("max(side = 2) OVER (PARTITION BY trace_id, span_id)", "self_rhs"))
		selfLHS, selfRHS = "self_lhs", "self_rhs"
	}
	counted := sql.NewWith(sql.NewSelect().Select(cols...).From(sql.NewWithRef(keyed)), alias+"_counted")

	cond := rel.result.cond(
		fmt.Sprintf("reachable = 1 AND lhs_n > %s", selfLHS),
		fmt.Sprintf("reachable = 1 AND rhs_n > %s", selfRHS))
	return sql.NewSelect().
		With(lhs, rhs).
		AddWith(append(ctes, rows, keyed, counted)...).
		Distinct(true).
		Select(spanRowCols()...).
		From(sql.NewWithRef(counted)).
		AndWhere(rawCond(keepCond(o.Keep, cond))), nil
}

// transitive relates a RHS span to a LHS span among its ancestors
// (descendant) or its descendants (ancestor).
type transitive struct {
	descendant bool
	result     spanResult
}

var transitiveOps = map[traceql_ir.SpansetOperator]transitive{
	traceql_ir.OpDescendant:      {descendant: true, result: resultRHS},
	traceql_ir.OpAncestor:        {result: resultRHS},
	traceql_ir.OpNotDescendant:   {descendant: true, result: resultNot},
	traceql_ir.OpNotAncestor:     {result: resultNot},
	traceql_ir.OpUnionDescendant: {descendant: true, result: resultUnion},
	traceql_ir.OpUnionAncestor:   {result: resultUnion},
}

// TransitivePlanner relates the span rows of LHS and RHS by ancestry. Only
// spans that reach a root relate.
type TransitivePlanner struct {
	structuralOp
}

func (t *TransitivePlanner) Process(ctx *shared.PlannerContext) (sql.ISelect, error) {
	rel, ok := transitiveOps[t.Op]
	if !ok {
		return nil, fmt.Errorf("%s is not a transitive operator", t.Op)
	}
	alias := t.Prefix + "transitive"
	lhs, rhs, err := processSides(ctx, t.LHS, t.RHS, alias)
	if err != nil {
		return nil, err
	}
	// Only a union matches LHS spans.
	lhsTarget := sideNone
	if rel.result == resultUnion {
		lhsTarget = sideRHS
	}
	// A descendant relation matches RHS spans by up (an LHS ancestor) and LHS
	// spans by down (an RHS descendant); an ancestor relation the other way.
	flags, rhsFlag, lhsFlag := ancestryFlags{up: sideLHS, down: lhsTarget}, "up", "down"
	if !rel.descendant {
		flags, rhsFlag, lhsFlag = ancestryFlags{up: lhsTarget, down: sideLHS}, "down", "up"
	}
	ctes, rows := operandRows(ctx, alias, lhs, rhs, flags)

	final := rel.result.cond(
		fmt.Sprintf("reachable = 1 AND %s = 1", rhsFlag),
		fmt.Sprintf("reachable = 1 AND %s = 1", lhsFlag))
	// Down marks spread through unresolved spans, so an operator reading them
	// returns nothing from a trace with an unresolved span, negations included.
	if flags.down != sideNone {
		final = fmt.Sprintf("unresolved = 0 AND (%s)", final)
	}
	return sql.NewSelect().
		With(lhs, rhs).
		AddWith(append(ctes, rows)...).
		Distinct(true).
		Select(spanRowCols()...).
		From(sql.NewWithRef(rows)).
		AndWhere(rawCond(keepCond(t.Keep, final))), nil
}

// ancestryFlags are the sides a pointer jump looks for: up among a span's
// ancestors, down among its descendants. sideNone leaves a flag 0.
type ancestryFlags struct {
	up, down operandSide
}

// reachOnly is whether only the spans that reach a root are asked for.
func (f ancestryFlags) reachOnly() bool { return f == ancestryFlags{} }

// operandRows returns <alias>_rows, the span rows of lhs and rhs with their
// ancestry, and the CTEs it reads. With f.down, they have a per-trace unresolved.
func operandRows(ctx *shared.PlannerContext, alias string, lhs, rhs *sql.With, f ancestryFlags) ([]*sql.With, *sql.With) {
	sides := sql.NewWith(sql.NewSelect().
		Select(append(spanRowCols(), sql.NewSimpleCol("side", "side"))...).
		From(sql.NewCol(&union{selects: []sql.ISelect{
			spanRows(lhs, sql.NewSimpleCol("toUInt8(1)", "side")),
			spanRows(rhs, sql.NewSimpleCol("toUInt8(2)", "side")),
		}}, alias+"_operands")),
		alias+"_sides")
	nodes := treeNodes(ctx, alias, sides, f)
	jump := ancestryJump(ctx, alias, nodes, f)

	cols := []sql.SQLObject{
		sql.NewSimpleCol("trace_id", "trace_id"),
		sql.NewSimpleCol("node", "span_id"),
		sql.NewSimpleCol("parent", "parent"),
		sql.NewSimpleCol(fmt.Sprintf("toUInt8(cut = 0 AND NOT (%s))", unresolvedRow), "reachable"),
		sql.NewSimpleCol("up", "up"),
		sql.NewSimpleCol("down", "down"),
		sql.NewSimpleCol("lhs_ts", "lhs_ts"),
		sql.NewSimpleCol("rhs_ts", "rhs_ts"),
	}
	rowCols := []sql.SQLObject{
		sql.NewSimpleCol("trace_id", "trace_id"),
		sql.NewSimpleCol("span_id", "span_id"),
		sql.NewSimpleCol("o.1", "timestamp_ns"),
		sql.NewSimpleCol("o.2", "side"),
		sql.NewSimpleCol("parent", "parent"),
		sql.NewSimpleCol("reachable", "reachable"),
		sql.NewSimpleCol("up", "up"),
		sql.NewSimpleCol("down", "down"),
	}
	if f.down != sideNone {
		cols = append(cols, sql.NewSimpleCol(fmt.Sprintf("max(%s) OVER (PARTITION BY trace_id)", unresolvedRow), "unresolved"))
		rowCols = append(rowCols, sql.NewSimpleCol("unresolved", "unresolved"))
	}
	resolved := sql.NewWith(sql.NewSelect().
		Select(cols...).
		From(sql.NewWithRef(jump)).
		AndWhere(rawCond("jumps = rounds")),
		alias+"_resolved")
	rows := sql.NewWith(sql.NewSelect().
		Select(rowCols...).
		From(sql.NewWithRef(resolved)).
		Join(sql.NewJoin("array", sql.NewRawObject(
			"arrayConcat(arrayMap(t -> (t, toUInt8(1)), lhs_ts), arrayMap(t -> (t, toUInt8(2)), rhs_ts)) AS o"), nil)),
		alias+"_rows")
	return []*sql.With{sides, nodes, jump, resolved}, rows
}

// treeNodes is <alias>_nodes: every operand span, and the stored spans (found)
// of traces on both sides. With f.reachOnly, missing parents get a row too.
func treeNodes(ctx *shared.PlannerContext, alias string, sides *sql.With, f ancestryFlags) *sql.With {
	const parentID = "toFixedString(substring(traces.parent_id, 1, 8), 8)"
	candidates := sql.NewSelect().
		Select(sql.NewRawObject("trace_id")).
		From(sql.NewWithRef(sides)).
		GroupBy(sql.NewRawObject("trace_id")).
		AndHaving(rawCond("uniqExact(side) = 2"))
	// Stored spans are side 0 and their parents side 3, read with no time bound.
	spanID, parent, side := "traces.span_id", parentID, "toUInt8(0)"
	stored := sql.NewSelect().
		From(sql.NewSimpleCol(tracesTable(ctx), "traces")).
		AndWhere(inSubquery(ctx, sql.NewRawObject("traces.trace_id"), candidates))
	keepPortion(ctx, stored)
	if f.reachOnly() {
		spanID, parent, side = "e.1", "e.2", "e.3"
		stored.Join(sql.NewJoin("array", sql.NewRawObject(fmt.Sprintf(
			"arrayFilter(e -> e.3 = 0 OR e.1 != %[1]s, [(traces.span_id, %[2]s, toUInt8(0)), (%[2]s, %[1]s, toUInt8(3))]) AS e",
			zeroSpanID, parentID)), nil))
	}
	stored.Select(
		sql.NewSimpleCol("traces.trace_id", "trace_id"),
		sql.NewSimpleCol(spanID, "span_id"),
		sql.NewSimpleCol(parent, "parent"),
		sql.NewSimpleCol("toInt64(0)", "timestamp_ns"),
		sql.NewSimpleCol(side, "side"))
	operands := sql.NewSelect().
		Select(
			sql.NewSimpleCol("trace_id", "trace_id"),
			sql.NewSimpleCol("span_id", "span_id"),
			sql.NewSimpleCol(zeroSpanID, "parent"),
			sql.NewSimpleCol("toInt64(timestamp_ns)", "timestamp_ns"),
			sql.NewSimpleCol("side", "side")).
		From(sql.NewWithRef(sides))

	cols := []sql.SQLObject{
		sql.NewSimpleCol("trace_id", "trace_id"),
		sql.NewSimpleCol("span_id", "span_id"),
		sql.NewSimpleCol("max(side = 0)", "found"),
		sql.NewSimpleCol("anyIf(parent, side = 0)", "parent"),
		sql.NewSimpleCol("groupArrayIf(timestamp_ns, side = 1)", "lhs_ts"),
		sql.NewSimpleCol("groupArrayIf(timestamp_ns, side = 2)", "rhs_ts"),
	}
	if f.reachOnly() {
		cols = append(cols, sql.NewSimpleCol("toUInt8(max(side = 3) = 1 AND max(side = 0) = 0)", "missing"))
	}
	return sql.NewWith(sql.NewSelect().
		Select(cols...).
		From(sql.NewCol(&union{selects: []sql.ISelect{stored, operands}}, alias+"_spans")).
		GroupBy(sql.NewRawObject("trace_id"), sql.NewRawObject("span_id")),
		alias+"_nodes")
}

// ancestryJump is <alias>_jump, a pointer jump over nodes. A node's last row has
// jumps = rounds; cut means its chain or trace has no root.
func ancestryJump(ctx *shared.PlannerContext, alias string, nodes *sql.With, f ancestryFlags) *sql.With {
	// A trace takes one jump per doubling of its spans. Past the limit, one
	// extra jump tells a found ancestor from a missing one.
	limit := ancestryRounds(ctx)
	const perTrace = "OVER (PARTITION BY trace_id)"
	hasRoot := fmt.Sprintf("max(found = 1 AND parent = %s) %s = 1", zeroSpanID, perTrace)
	recurse := "found = 1"
	if f.reachOnly() {
		recurse = fmt.Sprintf("found = 1 AND %s AND max(missing) %s = 1", hasRoot, perTrace)
	}
	rounds := fmt.Sprintf("toUInt32(if(%s, least(%d, greatest(1, ceil(log2(countIf(found = 1) %s + 1)))), 0))",
		recurse, limit+1, perTrace)
	anchor := sql.NewSelect().
		Select(
			sql.NewSimpleCol("trace_id", "trace_id"),
			sql.NewSimpleCol("span_id", "node"),
			sql.NewSimpleCol("parent", "parent"),
			sql.NewSimpleCol("found", "found"),
			sql.NewSimpleCol("lhs_ts", "lhs_ts"),
			sql.NewSimpleCol("rhs_ts", "rhs_ts"),
			sql.NewSimpleCol(rounds, "rounds"),
			sql.NewSimpleCol(fmt.Sprintf("if(rounds > 0, parent, %s)", zeroSpanID), "anc"),
			sql.NewSimpleCol(fmt.Sprintf("toUInt8(found = 0 OR NOT (%s))", hasRoot), "cut"),
			sql.NewSimpleCol("toUInt8(0)", "up"),
			sql.NewSimpleCol("toUInt8(0)", "down"),
			sql.NewSimpleCol("toUInt32(0)", "jumps")).
		From(sql.NewWithRef(nodes))

	// After j jumps x's flags cover its ancestors up to 2^j-1 away, and those
	// of y, the row of x.anc, the next 2^j-1. A y that is not found is missing.
	return sql.NewRecursiveWith(anchor, alias+"_jump", func(self *sql.WithRef) sql.ISelect {
		const yFound = "ifNull(y.found, 0) = 1"
		up, down := "x.up", "x.down"
		if f.up != sideNone {
			up = fmt.Sprintf("toUInt8(x.up = 1 OR (x.anc != %s AND (notEmpty(y.%s) OR ifNull(y.up, 0) = 1)))",
				zeroSpanID, f.up.timestamps())
		}
		if f.down != sideNone {
			down = "toUInt8(x.down = 1 OR ifNull(d.hit, 0) = 1)"
		}
		step := sql.NewSelect().
			Select(
				sql.NewSimpleCol("x.trace_id", "trace_id"),
				sql.NewSimpleCol("x.node", "node"),
				sql.NewSimpleCol("x.parent", "parent"),
				sql.NewSimpleCol("x.found", "found"),
				sql.NewSimpleCol("x.lhs_ts", "lhs_ts"),
				sql.NewSimpleCol("x.rhs_ts", "rhs_ts"),
				sql.NewSimpleCol("x.rounds", "rounds"),
				sql.NewSimpleCol(fmt.Sprintf("if(x.anc = %[1]s OR NOT (%[2]s), %[1]s, if(x.jumps = %[3]d, x.anc, y.anc))",
					zeroSpanID, yFound, limit), "anc"),
				sql.NewSimpleCol(fmt.Sprintf("toUInt8(x.cut = 1 OR (x.anc != %s AND (NOT (%s) OR y.cut = 1)))",
					zeroSpanID, yFound), "cut"),
				sql.NewSimpleCol(up, "up"),
				sql.NewSimpleCol(down, "down"),
				sql.NewSimpleCol("toUInt32(x.jumps + 1)", "jumps")).
			From(sql.NewCol(self, "x")).
			Join(sql.NewJoin("left", sql.NewCol(self, "y"), sameSpan("y.node", "x.anc"))).
			AndWhere(rawCond("x.jumps < x.rounds"))
		if f.down != sideNone {
			// A down-side span, or one with a down-side descendant, marks anc.
			marked := sql.NewSelect().
				Select(
					sql.NewSimpleCol("trace_id", "trace_id"),
					sql.NewSimpleCol("anc", "node"),
					sql.NewSimpleCol("toUInt8(1)", "hit")).
				From(self).
				AndWhere(rawCond(fmt.Sprintf("(notEmpty(%s) OR down = 1) AND anc != %s", f.down.timestamps(), zeroSpanID))).
				GroupBy(sql.NewRawObject("trace_id"), sql.NewRawObject("anc"))
			// The one-select union puts marked in parentheses.
			step.AddJoin(sql.NewJoin("left",
				sql.NewCol(&union{selects: []sql.ISelect{marked}}, "d"), sameSpan("d.node", "x.node")))
		}
		return step
	})
}

// ancestryRounds is the number of pointer-jumping rounds: chains up to 2^R
// spans deep resolve.
func ancestryRounds(ctx *shared.PlannerContext) int {
	if ctx.AncestryRounds > 0 {
		return ctx.AncestryRounds
	}
	return traceqlconfig.DefaultAncestryRounds
}

// sameSpan joins two aliased rows on trace id and the given span id columns.
func sameSpan(left, right string) sql.SQLCondition {
	alias := func(col string) string { return strings.SplitN(col, ".", 2)[0] }
	return sql.And(
		sql.Eq(sql.NewRawObject(alias(left)+".trace_id"), sql.NewRawObject(alias(right)+".trace_id")),
		sql.Eq(sql.NewRawObject(left), sql.NewRawObject(right)))
}
