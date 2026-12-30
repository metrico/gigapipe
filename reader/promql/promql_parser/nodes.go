package promql_parser

import (
	"github.com/metrico/qryn/v5/reader/promql/metricread"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
)

type Expr struct {
	Expr        parser.Expr
	Substitutes map[string]*Substitute
	// EarliestMs is the earliest instant the query reads: its start less its lookback.
	EarliestMs int64
}

// Substitute is an expression the querier answers with its pushdown's points instead of the
// engine, selected by a matcher on its MetricName.
type Substitute struct {
	MetricName string
	Node       parser.Node
	Pushdown   metricread.Pushdown
}

const (
	TPVectorSelector = 0
	TPLabelMatcher   = 1
)

type Node interface {
	GetNodeType() int
}

type VectorSelector struct {
	node *parser.VectorSelector
}

func (v *VectorSelector) GetNodeType() int {
	return TPVectorSelector
}

func (v *VectorSelector) GetLabelMatchers() []*LabelMatcher {
	res := make([]*LabelMatcher, len(v.node.LabelMatchers))
	for i, v := range v.node.LabelMatchers {
		res[i] = &LabelMatcher{
			Node: v,
		}
	}
	return res
}

type LabelMatcher struct {
	Node *labels.Matcher
}

func (l *LabelMatcher) GetNodeType() int {
	return TPLabelMatcher
}

func (l *LabelMatcher) GetOp() string {
	switch l.Node.Type {
	case labels.MatchEqual:
		return "="
	case labels.MatchNotEqual:
		return "!="
	case labels.MatchRegexp:
		return "=~"
	}
	//case labels.MatchNotRegexp:
	return "!~"
}

func (l *LabelMatcher) GetLabel() string {
	return l.Node.Name
}

func (l *LabelMatcher) GetVal() string {
	return l.Node.Value
}
