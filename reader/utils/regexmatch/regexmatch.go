// Package regexmatch builds regular expressions for label matchers.
package regexmatch

// AnchorLabelRegex makes re match a whole label value, with . matching newlines.
func AnchorLabelRegex(re string) string {
	return "(?s)^(?:" + re + ")$"
}
