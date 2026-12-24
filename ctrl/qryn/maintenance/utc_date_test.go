package maintenance

import (
	"strings"
	"testing"

	"github.com/metrico/qryn/v5/ctrl/qryn/sql"
)

const utcDate = "toDate(toDateTime(intDiv(timestamp_ns, 1000000000), 'UTC')) as date"

// Each view that derives date from timestamp_ns gets the UTC date through
// an appended MODIFY QUERY.
func TestViewDatesAreUTC(t *testing.T) {
	for _, c := range []struct{ file, script, view string }{
		{"profiles.sql", sql.ProfilesScript, "profiles_series_mv"},
		{"traces.sql", sql.TracesScript, "traces_input_tags_mv"},
	} {
		stmts, err := getSQLFile(c.script)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, s := range stmts {
			if !strings.HasPrefix(s, "ALTER TABLE {{.DB}}."+c.view+" {{.OnCluster}} MODIFY QUERY") {
				continue
			}
			found = true
			if !strings.Contains(s, utcDate) {
				t.Errorf("%s: %s MODIFY QUERY lacks the UTC date", c.file, c.view)
			}
		}
		if !found {
			t.Errorf("%s: no MODIFY QUERY for %s", c.file, c.view)
		}
	}
}
