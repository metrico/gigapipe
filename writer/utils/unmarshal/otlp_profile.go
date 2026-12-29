package unmarshal

import (
	"fmt"
	"io"
	"slices"

	"github.com/go-faster/city"
	sharedotlp "github.com/metrico/qryn/v5/shared/otlp"
	"github.com/metrico/qryn/v5/writer/model"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/pprofile/pprofileotlp"
)

// otlpProfilePayloadType is the storage payload_type for OTLP profile rows;
// sourced from shared/otlp so writer and reader share one definition.
const otlpProfilePayloadType = sharedotlp.ProfilePayloadType

type otlpProfileMeta struct {
	TimestampNs      uint64
	DurationNs       uint64
	Type             string
	ServiceName      string
	SampleTypesUnits []model.StrStr
	PeriodType       string
	PeriodUnit       string
	Tags             []model.StrStr
}

// strAt safely resolves a string-table index; returns "" for out-of-range.
func strAt(st pcommon.StringSlice, idx int32) string {
	if idx < 0 || int(idx) >= st.Len() {
		return ""
	}
	return st.At(int(idx))
}

// sortedInt32Keys returns the keys of a set sorted ascending (deterministic remap).
func sortedInt32Keys(m map[int32]struct{}) []int32 {
	out := make([]int32, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// buildRemap numbers the referenced entries of one dictionary table from 1:
// index 0 of every table is its zero value, which OTLP profiles reserve as
// "not set". A reference to a source entry 0 that is the zero value keeps index
// 0; a source entry 0 that holds data (a producer predating the rule) gets its
// own index like any other entry. It returns the remap and the source indices
// to copy, in order, after the zero entry.
func buildRemap(keys []int32, srcZeroAt0 bool) (map[int32]int32, []int32) {
	r := make(map[int32]int32, len(keys))
	if len(keys) > 0 && keys[0] == 0 && srcZeroAt0 {
		r[0] = 0
		keys = keys[1:]
	}
	for i, oldI := range keys {
		r[oldI] = int32(i + 1)
	}
	return r, keys
}

// Zero-value checks for entry 0 of each dictionary table.
func isZeroFunction(f pprofile.Function) bool {
	return f.NameStrindex() == 0 && f.SystemNameStrindex() == 0 && f.FilenameStrindex() == 0 && f.StartLine() == 0
}

func isZeroMapping(m pprofile.Mapping) bool {
	return m.MemoryStart() == 0 && m.MemoryLimit() == 0 && m.FileOffset() == 0 &&
		m.FilenameStrindex() == 0 && m.AttributeIndices().Len() == 0
}

func isZeroLocation(l pprofile.Location) bool {
	return l.MappingIndex() == 0 && l.Address() == 0 && l.Lines().Len() == 0 && l.AttributeIndices().Len() == 0
}

func isZeroAttribute(a pprofile.KeyValueAndUnit) bool {
	return a.KeyStrindex() == 0 && a.UnitStrindex() == 0 && a.Value().Type() == pcommon.ValueTypeEmpty
}

func isZeroLink(l pprofile.Link) bool {
	return l.TraceID().IsEmpty() && l.SpanID().IsEmpty()
}

// sliceOTLPProfile builds a standalone ExportRequest carrying exactly one profile
// plus ONLY the dictionary entries that profile transitively references, compacted
// and index-remapped. The stored payload decodes independently at read time without
// dragging along the whole shared dictionary (which otherwise dominates payload size
// and write/read CPU on batched exports).
func sliceOTLPProfile(p pprofile.Profile, dict pprofile.ProfilesDictionary) ([]byte, error) {
	srcStr := dict.StringTable()
	srcFunc := dict.FunctionTable()
	srcLoc := dict.LocationTable()
	srcMap := dict.MappingTable()
	srcStack := dict.StackTable()
	srcAttr := dict.AttributeTable()
	srcLink := dict.LinkTable()

	refStr := map[int32]struct{}{}
	refFunc := map[int32]struct{}{}
	refLoc := map[int32]struct{}{}
	refMap := map[int32]struct{}{}
	refStack := map[int32]struct{}{}
	refAttr := map[int32]struct{}{}
	refLink := map[int32]struct{}{}

	addStr := func(i int32) {
		if i >= 0 && int(i) < srcStr.Len() {
			refStr[i] = struct{}{}
		}
	}
	addAttrIdxs := func(s pcommon.Int32Slice) {
		for k := 0; k < s.Len(); k++ {
			if i := s.At(k); i >= 0 && int(i) < srcAttr.Len() {
				refAttr[i] = struct{}{}
			}
		}
	}

	// 1. Seed from the profile itself (sample/period types, profile + sample
	//    attributes, referenced stacks and links). Order 1..6 below is a single
	//    ordered pass: the graph is acyclic toward strings (leaves), and every
	//    contributor to a set runs before that set is expanded.
	addStr(p.SampleType().TypeStrindex())
	addStr(p.SampleType().UnitStrindex())
	addStr(p.PeriodType().TypeStrindex())
	addStr(p.PeriodType().UnitStrindex())
	addAttrIdxs(p.AttributeIndices())
	for si := 0; si < p.Samples().Len(); si++ {
		s := p.Samples().At(si)
		if idx := s.StackIndex(); idx >= 0 && int(idx) < srcStack.Len() {
			refStack[idx] = struct{}{}
		}
		addAttrIdxs(s.AttributeIndices())
		if idx := s.LinkIndex(); idx >= 0 && int(idx) < srcLink.Len() {
			refLink[idx] = struct{}{}
		}
	}
	// 2. Stacks -> locations.
	for idx := range refStack {
		li := srcStack.At(int(idx)).LocationIndices()
		for k := 0; k < li.Len(); k++ {
			if l := li.At(k); l >= 0 && int(l) < srcLoc.Len() {
				refLoc[l] = struct{}{}
			}
		}
	}
	// 3. Locations -> mappings, functions, attributes.
	for idx := range refLoc {
		loc := srcLoc.At(int(idx))
		if m := loc.MappingIndex(); m >= 0 && int(m) < srcMap.Len() {
			refMap[m] = struct{}{}
		}
		lines := loc.Lines()
		for k := 0; k < lines.Len(); k++ {
			if f := lines.At(k).FunctionIndex(); f >= 0 && int(f) < srcFunc.Len() {
				refFunc[f] = struct{}{}
			}
		}
		addAttrIdxs(loc.AttributeIndices())
	}
	// 4. Mappings -> strings, attributes.
	for idx := range refMap {
		m := srcMap.At(int(idx))
		addStr(m.FilenameStrindex())
		addAttrIdxs(m.AttributeIndices())
	}
	// 5. Functions -> strings.
	for idx := range refFunc {
		f := srcFunc.At(int(idx))
		addStr(f.NameStrindex())
		addStr(f.SystemNameStrindex())
		addStr(f.FilenameStrindex())
	}
	// 6. Attributes -> strings.
	for idx := range refAttr {
		a := srcAttr.At(int(idx))
		addStr(a.KeyStrindex())
		addStr(a.UnitStrindex())
	}

	remapStr, strKeys := buildRemap(sortedInt32Keys(refStr), srcStr.Len() > 0 && srcStr.At(0) == "")
	remapFunc, funcKeys := buildRemap(sortedInt32Keys(refFunc), srcFunc.Len() > 0 && isZeroFunction(srcFunc.At(0)))
	remapLoc, locKeys := buildRemap(sortedInt32Keys(refLoc), srcLoc.Len() > 0 && isZeroLocation(srcLoc.At(0)))
	remapMap, mapKeys := buildRemap(sortedInt32Keys(refMap), srcMap.Len() > 0 && isZeroMapping(srcMap.At(0)))
	remapStack, stackKeys := buildRemap(sortedInt32Keys(refStack), srcStack.Len() > 0 && srcStack.At(0).LocationIndices().Len() == 0)
	remapAttr, attrKeys := buildRemap(sortedInt32Keys(refAttr), srcAttr.Len() > 0 && isZeroAttribute(srcAttr.At(0)))
	remapLink, linkKeys := buildRemap(sortedInt32Keys(refLink), srcLink.Len() > 0 && isZeroLink(srcLink.At(0)))

	// remapIdx returns the new index for old. An index outside its source table
	// (negative or past the end) references nothing and becomes 0, "not set",
	// so the slice never holds an index outside its own tables.
	remapIdx := func(old int32, remap map[int32]int32) int32 {
		return remap[old]
	}
	remapIdxSlice := func(s pcommon.Int32Slice, remap map[int32]int32) []int32 {
		out := make([]int32, 0, s.Len())
		for k := 0; k < s.Len(); k++ {
			if nv, ok := remap[s.At(k)]; ok {
				out = append(out, nv)
			}
		}
		return out
	}

	out := pprofile.NewProfiles()
	dst := out.Dictionary()

	// Every table starts with its zero value at index 0.
	dstStr := dst.StringTable()
	dstStr.Append("")
	dst.FunctionTable().AppendEmpty()
	dst.MappingTable().AppendEmpty()
	dst.LocationTable().AppendEmpty()
	dst.StackTable().AppendEmpty()
	dst.AttributeTable().AppendEmpty()
	dst.LinkTable().AppendEmpty()

	for _, old := range strKeys {
		dstStr.Append(srcStr.At(int(old)))
	}
	for _, old := range funcKeys {
		f := srcFunc.At(int(old))
		nf := dst.FunctionTable().AppendEmpty()
		nf.SetNameStrindex(remapIdx(f.NameStrindex(), remapStr))
		nf.SetSystemNameStrindex(remapIdx(f.SystemNameStrindex(), remapStr))
		nf.SetFilenameStrindex(remapIdx(f.FilenameStrindex(), remapStr))
		nf.SetStartLine(f.StartLine())
	}
	for _, old := range mapKeys {
		m := srcMap.At(int(old))
		nm := dst.MappingTable().AppendEmpty()
		m.CopyTo(nm)
		nm.SetFilenameStrindex(remapIdx(m.FilenameStrindex(), remapStr))
		nm.AttributeIndices().FromRaw(remapIdxSlice(m.AttributeIndices(), remapAttr))
	}
	for _, old := range locKeys {
		l := srcLoc.At(int(old))
		nl := dst.LocationTable().AppendEmpty()
		l.CopyTo(nl)
		nl.SetMappingIndex(remapIdx(l.MappingIndex(), remapMap))
		lines := nl.Lines()
		for k := 0; k < lines.Len(); k++ {
			ln := lines.At(k)
			ln.SetFunctionIndex(remapIdx(ln.FunctionIndex(), remapFunc))
		}
		nl.AttributeIndices().FromRaw(remapIdxSlice(l.AttributeIndices(), remapAttr))
	}
	for _, old := range stackKeys {
		s := srcStack.At(int(old))
		ns := dst.StackTable().AppendEmpty()
		ns.LocationIndices().FromRaw(remapIdxSlice(s.LocationIndices(), remapLoc))
	}
	for _, old := range attrKeys {
		a := srcAttr.At(int(old))
		na := dst.AttributeTable().AppendEmpty()
		a.CopyTo(na)
		na.SetKeyStrindex(remapIdx(a.KeyStrindex(), remapStr))
		na.SetUnitStrindex(remapIdx(a.UnitStrindex(), remapStr))
	}
	for _, old := range linkKeys {
		srcLink.At(int(old)).CopyTo(dst.LinkTable().AppendEmpty())
	}

	rp := out.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	np := sp.Profiles().AppendEmpty()
	p.CopyTo(np)
	np.SampleType().SetTypeStrindex(remapIdx(np.SampleType().TypeStrindex(), remapStr))
	np.SampleType().SetUnitStrindex(remapIdx(np.SampleType().UnitStrindex(), remapStr))
	np.PeriodType().SetTypeStrindex(remapIdx(np.PeriodType().TypeStrindex(), remapStr))
	np.PeriodType().SetUnitStrindex(remapIdx(np.PeriodType().UnitStrindex(), remapStr))
	np.AttributeIndices().FromRaw(remapIdxSlice(np.AttributeIndices(), remapAttr))
	for si := 0; si < np.Samples().Len(); si++ {
		s := np.Samples().At(si)
		s.SetStackIndex(remapIdx(s.StackIndex(), remapStack))
		s.AttributeIndices().FromRaw(remapIdxSlice(s.AttributeIndices(), remapAttr))
		s.SetLinkIndex(remapIdx(s.LinkIndex(), remapLink))
	}

	return pprofileotlp.NewExportRequestFromProfiles(out).MarshalProto()
}

func extractOTLPMeta(res pcommon.Resource, scope pcommon.InstrumentationScope,
	p pprofile.Profile, dict pprofile.ProfilesDictionary) otlpProfileMeta {
	st := dict.StringTable()

	sampleType := strAt(st, p.SampleType().TypeStrindex())
	sampleUnit := strAt(st, p.SampleType().UnitStrindex())

	m := otlpProfileMeta{
		TimestampNs:      uint64(p.Time()),
		DurationNs:       p.DurationNano(),
		Type:             sampleType,
		SampleTypesUnits: []model.StrStr{{Str1: sampleType, Str2: sampleUnit}},
		PeriodType:       strAt(st, p.PeriodType().TypeStrindex()),
		PeriodUnit:       strAt(st, p.PeriodType().UnitStrindex()),
	}

	appendAttrs := func(attrs pcommon.Map) {
		attrs.Range(func(k string, v pcommon.Value) bool {
			// service.name is consumed into ServiceName below; every other
			// attribute stays queryable as a tag, the fallback candidates
			// (process.executable.name and friends) included.
			if k == "service.name" {
				return true
			}
			m.Tags = append(m.Tags, model.StrStr{Str1: k, Str2: v.AsString()})
			return true
		})
	}
	appendAttrs(res.Attributes())
	appendAttrs(scope.Attributes())

	// The eBPF profiler sets service.name only for processes it can link to an
	// APM agent, so for whole-machine profiling the name has to come from the
	// process itself. The candidate list is shared with the traces path so a
	// process resolves to the same service name whichever signal it emitted.
	lookup := func(key string) string {
		if v, ok := res.Attributes().Get(key); ok {
			if sv := v.AsString(); sv != "" {
				return sv
			}
		}
		if v, ok := scope.Attributes().Get(key); ok {
			return v.AsString()
		}
		return ""
	}
	m.ServiceName = resolveOTLPServiceName(otlpServiceNameKeys, "unknown_service", lookup)

	return m
}

// otlpFrameNamer resolves location indices to frame names over the dictionary of
// one OTLP export, memoizing what it resolves.
//
// The scope is deliberately the whole export, not one profile. A dictionary is
// shared by every profile in the export and is immutable once decoded, so a
// location resolves to the same name for all of them — and the eBPF profiler is
// exactly the producer that sends many small profiles (one per process) whose
// stacks walk through the same shared-library and kernel locations. Resolving
// per export instead of per profile collapses that repetition.
//
// Not safe for concurrent use: decodeProfiles walks an export's profiles
// sequentially, and one namer belongs to one such walk.
type otlpFrameNamer struct {
	dict     pprofile.ProfilesDictionary
	locs     pprofile.LocationSlice
	mappings pprofile.MappingSlice
	// names is keyed by location index, buildIDs by mapping index. Neither is
	// pre-sized: a profile commonly touches a small fraction of a large shared
	// dictionary, and sizing to the table length would allocate for locations
	// the export never names.
	names    map[int32]string
	buildIDs map[int32]string
}

func newOTLPFrameNamer(dict pprofile.ProfilesDictionary) *otlpFrameNamer {
	return &otlpFrameNamer{
		dict:     dict,
		locs:     dict.LocationTable(),
		mappings: dict.MappingTable(),
		names:    map[int32]string{},
		buildIDs: map[int32]string{},
	}
}

// nameOf returns the frame name of the location at locIdx, or "n/a" when the
// index falls outside the dictionary's location table.
func (n *otlpFrameNamer) nameOf(locIdx int32) string {
	if locIdx < 0 || int(locIdx) >= n.locs.Len() {
		return "n/a"
	}
	if s, ok := n.names[locIdx]; ok {
		return s
	}
	s := n.frameName(n.locs.At(int(locIdx)))
	n.names[locIdx] = s
	return s
}

// frameName resolves a location's leaf function name, or a binary+offset
// fallback for frames the producer could not symbolize.
//
// The eBPF profiler symbolizes interpreted runtimes in-agent but leaves native
// frames unsymbolized: those carry no Line/Function, only an address and a
// Mapping. The address is a file-relative offset (not a runtime virtual
// address), so "<binary>+0x<offset>" is stable across processes and runs and
// merges correctly, while a bare "+0x<offset>" would name every such frame
// after nothing at all.
//
// The name is built from the Mapping the location points at:
//
//	<filename>@<build id>+0x<offset>   e.g. libc.so.6@a3f2c1d4+0x1234
//
// The filename is used exactly as the producer sends it, with no basename or
// path normalisation. Note the eBPF profiler sends a BASE filename, never a
// path (its libpf.Frame.FileName is documented as "the base filename of the
// executable"), so the filename alone cannot separate two same-named binaries
// shipped in different images. The truncated build id is what separates them,
// which is why it is in the name rather than only in the tags.
//
// Either component degrades independently: a mapping with no build id yields
// "<filename>+0x<offset>", and a location with no resolvable mapping at all
// yields the bare "+0x<offset>".
//
// A caveat on mapping index 0. Location.mapping_index is a plain int32 with no
// presence bit, so a producer that never sets it is indistinguishable on the
// wire from one that deliberately points at the first mapping. We take the
// spec-correct reading: index 0 is a reference to mapping 0, because the schema
// offers no way to say "no mapping". The consequence is that a producer which
// emits locations without mappings has those frames named after whichever
// binary happens to sit at index 0. Nothing can be done about that here; a
// heuristic (say, distrusting index 0 unless several mappings exist) would
// discard correct names for the common single-binary profile, which is the
// worse trade.
func (n *otlpFrameNamer) frameName(loc pprofile.Location) string {
	st := n.dict.StringTable()
	if loc.Lines().Len() > 0 {
		fnIdx := loc.Lines().At(0).FunctionIndex()
		if fnIdx >= 0 && int(fnIdx) < n.dict.FunctionTable().Len() {
			name := strAt(st, n.dict.FunctionTable().At(int(fnIdx)).NameStrindex())
			if name != "" {
				return name
			}
		}
	}
	binary, build := "", ""
	if mIdx := loc.MappingIndex(); mIdx >= 0 && int(mIdx) < n.mappings.Len() {
		binary = strAt(st, n.mappings.At(int(mIdx)).FilenameStrindex())
		build = n.shortBuildID(mIdx)
	}
	if build != "" {
		return fmt.Sprintf("%s@%s+0x%x", binary, build, loc.Address())
	}
	return fmt.Sprintf("%s+0x%x", binary, loc.Address())
}

// buildIDKeys are the build-id attribute keys a producer may set on a Mapping,
// in descending order of preference. GNU build ids come from the ELF note and
// are the most widely available; the Go build id only exists for Go binaries;
// the htlhash is the profiler's own file hash and is used only when neither
// real build id is present.
var buildIDKeys = [...]string{
	"process.executable.build_id.gnu",
	"process.executable.build_id.go",
	"process.executable.build_id.htlhash",
}

// buildIDLen is how much of the build id is kept in a frame name. Eight hex
// characters distinguish builds of the same binary while staying readable in a
// flamegraph label; the full id is 40 characters and would dominate the node.
const buildIDLen = 8

// shortBuildID returns the build id of the mapping at mIdx, resolving it at most
// once per mapping per export. A build id is a property of the mapping, not of
// the location, and a mapping backs every location in the binary it describes —
// so without the memo the attribute-table scan below would repeat for thousands
// of locations that all share one answer.
func (n *otlpFrameNamer) shortBuildID(mIdx int32) string {
	if s, ok := n.buildIDs[mIdx]; ok {
		return s
	}
	s := scanBuildID(n.mappings.At(int(mIdx)), n.dict)
	n.buildIDs[mIdx] = s
	return s
}

// scanBuildID returns the mapping's preferred build id, truncated, or "" when
// the mapping carries none.
//
// Preference runs over buildIDKeys, NOT over the order the producer happened to
// append the attributes in: a mapping carrying several build ids must always
// resolve to the same one, or the same frame would be named differently
// depending on attribute ordering and would stop merging with itself.
func scanBuildID(mp pprofile.Mapping, dict pprofile.ProfilesDictionary) string {
	st := dict.StringTable()
	at := dict.AttributeTable()
	ai := mp.AttributeIndices()
	for _, want := range buildIDKeys {
		for k := 0; k < ai.Len(); k++ {
			idx := ai.At(k)
			if idx < 0 || int(idx) >= at.Len() {
				continue
			}
			kv := at.At(int(idx))
			if strAt(st, kv.KeyStrindex()) != want {
				continue
			}
			if v := kv.Value().AsString(); v != "" {
				if len(v) > buildIDLen {
					return v[:buildIDLen]
				}
				return v
			}
		}
	}
	return ""
}

// buildOTLPTree converts one profile into the tree, function and value rows the
// insert path stores. namer carries the frame-name cache and is shared by every
// profile in the export (see otlpFrameNamer).
func buildOTLPTree(p pprofile.Profile, namer *otlpFrameNamer) (
	[]model.Function, []model.TreeRootStructure, []model.ValuesAgg) {

	dict := namer.dict
	st := dict.StringTable()
	sampleType := strAt(st, p.SampleType().TypeStrindex())
	sampleUnit := strAt(st, p.SampleType().UnitStrindex())
	valueName := fmt.Sprintf("%s:%s", sampleType, sampleUnit)

	stacks := dict.StackTable()

	funcs := map[uint64]string{}
	tree := map[uint64]*profTrieNode{}
	var totalSum int64
	var sampleCount int32

	for si := 0; si < p.Samples().Len(); si++ {
		sample := p.Samples().At(si)

		// aggregate this sample's values by sum
		var v int64
		for k := 0; k < sample.Values().Len(); k++ {
			v += sample.Values().At(k)
		}
		// A sample may carry only timestamps_unix_nano, one per observation, with
		// no values (e.g. the OpenTelemetry eBPF profiler's CPU samples). Its value
		// is then the number of observations.
		if sample.Values().Len() == 0 {
			v = int64(sample.TimestampsUnixNano().Len())
		}
		totalSum += v
		sampleCount++

		stackIdx := sample.StackIndex()
		if stackIdx < 0 || int(stackIdx) >= stacks.Len() {
			continue
		}
		li := stacks.At(int(stackIdx)).LocationIndices()

		parentId := uint64(0)
		for i := li.Len() - 1; i >= 0; i-- {
			name := namer.nameOf(li.At(i))
			fnId := city.CH64([]byte(name))
			funcs[fnId] = name
			nodeId := getNodeId(parentId, fnId, li.Len()-i)
			node := tree[nodeId]
			if node == nil {
				node = &profTrieNode{
					parentId: parentId,
					funcId:   fnId,
					nodeId:   nodeId,
					values:   []profTrieValue{{name: valueName}},
				}
				tree[nodeId] = node
			}
			node.values[0].total += v
			if i == 0 {
				node.values[0].self += v
			}
			parentId = nodeId
		}
	}

	// functions, ordered descending by id to match postProcessProf
	fnIdx := make([]uint64, 0, len(funcs))
	for id := range funcs {
		fnIdx = append(fnIdx, id)
	}
	slices.SortFunc(fnIdx, descendingID)
	functions := make([]model.Function, 0, len(fnIdx))
	for _, id := range fnIdx {
		functions = append(functions, model.Function{ValueInt64: id, ValueStr: funcs[id]})
	}

	// tree, ordered descending by node id to match postProcessProf
	tIdx := make([]uint64, 0, len(tree))
	for id := range tree {
		tIdx = append(tIdx, id)
	}
	slices.SortFunc(tIdx, descendingID)
	treeRes := make([]model.TreeRootStructure, 0, len(tIdx))
	for _, id := range tIdx {
		n := tree[id]
		vals := make([]model.ValuesArrTuple, len(n.values))
		for k, v := range n.values {
			vals[k] = model.ValuesArrTuple{ValueStr: v.name, FirstValueInt64: v.self, SecondValueInt64: v.total}
		}
		treeRes = append(treeRes, model.TreeRootStructure{
			Field1: n.parentId, Field2: n.funcId, Field3: n.nodeId, ValueArrTuple: vals,
		})
	}

	valuesAgg := []model.ValuesAgg{{ValueStr: valueName, ValueInt64: totalSum, ValueInt32: sampleCount}}
	return functions, treeRes, valuesAgg
}

// otlpProfilesDec decodes an OTLP profiles ExportRequest and emits one
// onProfiles call per profile in the request.
type otlpProfilesDec struct {
	ctx        *ParserCtx
	onProfiles onProfileHandler
}

func (d *otlpProfilesDec) SetOnProfile(h onProfileHandler) { d.onProfiles = h }

func (d *otlpProfilesDec) Decode() error {
	data, err := io.ReadAll(d.ctx.bodyReader)
	if err != nil {
		return fmt.Errorf("failed to read body: %w", err)
	}
	req := pprofileotlp.NewExportRequest()
	if err := req.UnmarshalProto(data); err != nil {
		return fmt.Errorf("failed to unmarshal OTLP profiles: %w", err)
	}
	return d.decodeProfiles(req.Profiles())
}

// decodeProfiles walks the resource/scope/profile tree of an already-decoded
// pprofile.Profiles value and emits one onProfiles call per profile. It is the
// shared core of both the HTTP body path (otlpProfilesDec.Decode) and the
// pre-decoded gRPC path (otlpProfilesPreDec.Decode).
func (d *otlpProfilesDec) decodeProfiles(profs pprofile.Profiles) error {
	dict := profs.Dictionary()
	namer := newOTLPFrameNamer(dict)

	rps := profs.ResourceProfiles()
	for i := 0; i < rps.Len(); i++ {
		rp := rps.At(i)
		sps := rp.ScopeProfiles()
		for j := 0; j < sps.Len(); j++ {
			sp := sps.At(j)
			ps := sp.Profiles()
			for k := 0; k < ps.Len(); k++ {
				p := ps.At(k)

				meta := extractOTLPMeta(rp.Resource(), sp.Scope(), p, dict)
				functions, tree, valuesAgg := buildOTLPTree(p, namer)
				payload, err := sliceOTLPProfile(p, dict)
				if err != nil {
					return fmt.Errorf("failed to slice OTLP profile: %w", err)
				}

				if err := d.onProfiles(
					meta.TimestampNs, meta.Type, meta.ServiceName,
					meta.SampleTypesUnits, meta.PeriodType, meta.PeriodUnit,
					meta.Tags, meta.DurationNs, otlpProfilePayloadType, payload,
					valuesAgg, tree, functions,
				); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// otlpProfilesPreDec decodes an already-decoded pprofile.Profiles value injected
// via withPreParsedBody (used by the gRPC receiver, where the collector framework
// has already unmarshalled the wire bytes). It reuses the exact same walk loop as
// the HTTP path via the shared decodeProfiles method.
type otlpProfilesPreDec struct {
	ctx        *ParserCtx
	onProfiles onProfileHandler
}

func (d *otlpProfilesPreDec) SetOnProfile(h onProfileHandler) { d.onProfiles = h }

// Decode does NO wire decoding: bodyObject was already unmarshalled by the gRPC
// collector framework. It only runs the shared OTLP-structure -> insert-row
// transform (decodeProfiles), the same conversion the HTTP path performs after
// its UnmarshalProto step.
func (d *otlpProfilesPreDec) Decode() error {
	profs, ok := d.ctx.bodyObject.(pprofile.Profiles)
	if !ok {
		return fmt.Errorf("expected pprofile.Profiles body object, got %T", d.ctx.bodyObject)
	}
	shared := &otlpProfilesDec{ctx: d.ctx, onProfiles: d.onProfiles}
	return shared.decodeProfiles(profs)
}

var UnmarshalOTLPProfilesProtoV2 = Build(
	withProfileParser(func(ctx *ParserCtx) iProfilesParser {
		return &otlpProfilesDec{ctx: ctx}
	}))

// OTLPProfilesFromProfiles builds a ParsingFunction that decodes an already-decoded
// pprofile.Profiles value (from the gRPC receiver) over the shared profiles loop,
// without re-marshalling.
func OTLPProfilesFromProfiles(profs pprofile.Profiles) ParsingFunction {
	return Build(
		withPreParsedBody(profs),
		withProfileParser(func(ctx *ParserCtx) iProfilesParser {
			return &otlpProfilesPreDec{ctx: ctx}
		}))
}
