package nestedset

import (
	"strings"
	"testing"
)

// A node reads its batch's edges from its own spans; a shard of a cluster
// reads them from every shard's, so a trace split across shards is numbered
// whole.
func TestEdgesReadTheSpansOfEveryShardOnACluster(t *testing.T) {
	const id = "00000000-0000-0000-0000-000000000001"
	for _, tc := range []struct {
		name, sql, from, in string
	}{
		{"node", localStatements(0, 1, replica{}).edges(id), "FROM tempo_traces\n",
			"WHERE trace_id IN (SELECT trace_id FROM tempo_traces_nested_set_batch"},
		{"cluster", clusterStatements("c", "db", 0, 1).edges(id), "FROM `db`.tempo_traces_dist\n",
			"WHERE trace_id GLOBAL IN (SELECT trace_id FROM `db`.tempo_traces_nested_set_batch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, want := range []string{tc.from, tc.in, "pass = toUUID('" + id + "')"} {
				if !strings.Contains(tc.sql, want) {
					t.Errorf("%q missing:\n%s", want, tc.sql)
				}
			}
		})
	}
}

// Rendering keeps each file's header a comment, whatever the tokens hold.
func TestPassHeadersStayComments(t *testing.T) {
	for _, sql := range []string{edgesSelect(tables{}, "x", false), edgesSelect(tables{db: "db"}, "x", true),
		numberSelect(tables{db: "db"}, "x")} {
		for _, line := range strings.Split(sql, "\n") {
			if strings.HasPrefix(line, "SELECT") || strings.HasPrefix(line, "WITH") {
				break
			}
			if line != "" && !strings.HasPrefix(line, "--") {
				t.Errorf("header line %q is not a comment", line)
			}
		}
	}
}
