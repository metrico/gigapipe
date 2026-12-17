package unmarshal

import (
	"bytes"
	"context"
	"testing"

	"github.com/go-faster/city"
	"github.com/metrico/qryn/v5/writer/model"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/pprofile/pprofileotlp"
)

func TestOTLPProfilesDecEmitsProfile(t *testing.T) {
	// Build a request with one symbolized profile.
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds", "main")
	f0 := dict.FunctionTable().AppendEmpty()
	f0.SetNameStrindex(3)
	l0 := dict.LocationTable().AppendEmpty()
	l0.Lines().AppendEmpty().SetFunctionIndex(0)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)
	rp := profs.ResourceProfiles().AppendEmpty()
	rp.Resource().Attributes().PutStr("service.name", "svc")
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SetTime(pcommon.Timestamp(1_700_000_000_000_000_000))
	p.SetDurationNano(1_000_000_000)
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	p.PeriodType().SetTypeStrindex(1)
	p.PeriodType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(42)

	body, err := pprofileotlp.NewExportRequestFromProfiles(profs).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}

	dec := &otlpProfilesDec{ctx: &ParserCtx{bodyReader: bytes.NewReader(body), ctx: context.Background()}}
	var gotType, gotSvc, gotPayloadType string
	var gotTs, gotDur uint64
	var gotAgg []model.ValuesAgg
	var gotPayloadLen int
	dec.SetOnProfile(func(timestampNs uint64, Type, serviceName string,
		stu []model.StrStr, pt, pu string, tags []model.StrStr, durationNs uint64,
		payloadType string, payload []byte, agg []model.ValuesAgg,
		tree []model.TreeRootStructure, fns []model.Function) error {
		gotType, gotSvc, gotPayloadType = Type, serviceName, payloadType
		gotTs, gotDur = timestampNs, durationNs
		gotAgg = agg
		gotPayloadLen = len(payload)
		return nil
	})

	if err := dec.Decode(); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if gotType != "cpu" || gotSvc != "svc" || gotPayloadType != otlpProfilePayloadType {
		t.Fatalf("meta: type=%q svc=%q ptype=%q", gotType, gotSvc, gotPayloadType)
	}
	if gotTs != 1_700_000_000_000_000_000 || gotDur != 1_000_000_000 {
		t.Fatalf("ts/dur: %d/%d", gotTs, gotDur)
	}
	if len(gotAgg) != 1 || gotAgg[0].ValueInt64 != 42 {
		t.Fatalf("agg: %+v", gotAgg)
	}
	if gotPayloadLen == 0 {
		t.Fatalf("empty payload")
	}
}

func TestOTLPProfilesMultiProfilePerRowFlush(t *testing.T) {
	// Two profiles that differ: service "a" value 10, service "b" value 99.
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds", "main")
	f0 := dict.FunctionTable().AppendEmpty()
	f0.SetNameStrindex(3)
	l0 := dict.LocationTable().AppendEmpty()
	l0.Lines().AppendEmpty().SetFunctionIndex(0)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)

	addProfile := func(svc string, val int64) {
		rp := profs.ResourceProfiles().AppendEmpty()
		rp.Resource().Attributes().PutStr("service.name", svc)
		sp := rp.ScopeProfiles().AppendEmpty()
		p := sp.Profiles().AppendEmpty()
		p.SetTime(pcommon.Timestamp(1_700_000_000_000_000_000))
		p.SetDurationNano(1_000_000_000)
		p.SampleType().SetTypeStrindex(1)
		p.SampleType().SetUnitStrindex(2)
		p.PeriodType().SetTypeStrindex(1)
		p.PeriodType().SetUnitStrindex(2)
		s := p.Samples().AppendEmpty()
		s.SetStackIndex(0)
		s.Values().Append(val)
	}
	addProfile("a", 10)
	addProfile("b", 99)

	body, err := pprofileotlp.NewExportRequestFromProfiles(profs).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}

	// Drive the REAL parserDoer profile-parse path (onProfile + doParseProfile),
	// mirroring how the controller consumes the res channel.
	doer := &parserDoer{
		ProfileParser: &otlpProfilesDec{ctx: &ParserCtx{
			bodyReader: bytes.NewReader(body),
			ctx:        context.Background(),
		}},
		ctx: &ParserCtx{ctx: context.Background()},
	}
	res := doer.Do()

	var profileResponses []*model.ProfileData
	for response := range res {
		if response.Error != nil {
			t.Fatalf("parser error: %v", response.Error)
		}
		if response.ProfileRequest == nil {
			continue
		}
		pd, ok := response.ProfileRequest.(*model.ProfileData)
		if !ok {
			t.Fatalf("ProfileRequest is %T, want *model.ProfileData", response.ProfileRequest)
		}
		profileResponses = append(profileResponses, pd)
	}

	if len(profileResponses) != 2 {
		t.Fatalf("want exactly 2 profile responses, got %d", len(profileResponses))
	}

	svcToAgg := map[string]int64{}
	for i, pd := range profileResponses {
		if len(pd.TimestampNs) != 1 {
			t.Fatalf("response %d: want single-row TimestampNs (len 1), got %d", i, len(pd.TimestampNs))
		}
		if len(pd.ValuesAgg) == 0 {
			t.Fatalf("response %d: empty ValuesAgg", i)
		}
		if len(pd.ServiceName) != 1 {
			t.Fatalf("response %d: want single ServiceName, got %v", i, pd.ServiceName)
		}
		svcToAgg[pd.ServiceName[0]] = pd.ValuesAgg[0].ValueInt64
	}

	// Arrays are per-profile, not collapsed to the last profile.
	if svcToAgg["a"] != 10 {
		t.Fatalf("service a ValuesAgg = %d, want 10 (arrays collapsed?)", svcToAgg["a"])
	}
	if svcToAgg["b"] != 99 {
		t.Fatalf("service b ValuesAgg = %d, want 99 (arrays collapsed?)", svcToAgg["b"])
	}
}

func TestPprofileDepDecodes(t *testing.T) {
	// Build a request with one resource/scope/profile, marshal, unmarshal.
	src := pprofile.NewProfiles()
	rp := src.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	sp.Profiles().AppendEmpty()

	reqOut := pprofileotlp.NewExportRequestFromProfiles(src)
	b, err := reqOut.MarshalProto()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	reqIn := pprofileotlp.NewExportRequest()
	if err := reqIn.UnmarshalProto(b); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	got := reqIn.Profiles().ResourceProfiles().At(0).ScopeProfiles().At(0).Profiles().Len()
	if got != 1 {
		t.Fatalf("want 1 profile, got %d", got)
	}
}

func TestExtractOTLPMeta(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	st := dict.StringTable()
	st.Append("", "cpu", "nanoseconds", "service.name", "checkout", "region", "eu")
	// indices: 0="",1="cpu",2="nanoseconds",3="service.name",4="checkout",5="region",6="eu"

	rp := profs.ResourceProfiles().AppendEmpty()
	rp.Resource().Attributes().PutStr("service.name", "checkout")
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SetTime(pcommon.Timestamp(1_700_000_000_000_000_000))
	p.SetDurationNano(5_000_000_000)
	p.SampleType().SetTypeStrindex(1) // "cpu"
	p.SampleType().SetUnitStrindex(2) // "nanoseconds"
	p.PeriodType().SetTypeStrindex(1) // "cpu"
	p.PeriodType().SetUnitStrindex(2) // "nanoseconds"

	m := extractOTLPMeta(rp.Resource(), sp.Scope(), p, dict)

	if m.ServiceName != "checkout" {
		t.Fatalf("service: %q", m.ServiceName)
	}
	if m.Type != "cpu" {
		t.Fatalf("type: %q", m.Type)
	}
	if len(m.SampleTypesUnits) != 1 || m.SampleTypesUnits[0].Str1 != "cpu" || m.SampleTypesUnits[0].Str2 != "nanoseconds" {
		t.Fatalf("sampleTypesUnits: %+v", m.SampleTypesUnits)
	}
	if m.PeriodType != "cpu" || m.PeriodUnit != "nanoseconds" {
		t.Fatalf("period: %q/%q", m.PeriodType, m.PeriodUnit)
	}
	if m.TimestampNs != 1_700_000_000_000_000_000 || m.DurationNs != 5_000_000_000 {
		t.Fatalf("ts/dur: %d/%d", m.TimestampNs, m.DurationNs)
	}
}

func TestExtractOTLPMetaDefaultsService(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "samples", "count")
	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)

	m := extractOTLPMeta(rp.Resource(), sp.Scope(), p, dict)
	if m.ServiceName != "unknown_service" {
		t.Fatalf("want unknown_service, got %q", m.ServiceName)
	}
}

func TestBuildOTLPTreeSymbolized(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	st := dict.StringTable()
	st.Append("", "cpu", "nanoseconds", "main", "work") // 3=main, 4=work

	// function table: fn0->main(name idx3), fn1->work(name idx4)
	f0 := dict.FunctionTable().AppendEmpty()
	f0.SetNameStrindex(3)
	f1 := dict.FunctionTable().AppendEmpty()
	f1.SetNameStrindex(4)

	// location table: loc0->main, loc1->work
	l0 := dict.LocationTable().AppendEmpty()
	l0.Lines().AppendEmpty().SetFunctionIndex(0)
	l1 := dict.LocationTable().AppendEmpty()
	l1.Lines().AppendEmpty().SetFunctionIndex(1)

	// stack: leaf-first [work(loc1), main(loc0)]
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(1, 0)

	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(10, 5) // summed = 15

	functions, tree, valuesAgg := buildOTLPTree(p, newOTLPFrameNamer(dict))

	// functions contains main and work
	names := map[string]bool{}
	for _, f := range functions {
		names[f.ValueStr] = true
	}
	if !names["main"] || !names["work"] {
		t.Fatalf("functions missing: %+v", functions)
	}

	// valuesAgg: one entry, sum 15, count 1
	if len(valuesAgg) != 1 || valuesAgg[0].ValueInt64 != 15 || valuesAgg[0].ValueInt32 != 1 {
		t.Fatalf("valuesAgg: %+v", valuesAgg)
	}

	// two tree nodes (main root, work leaf). root total=15 self=0; leaf total=15 self=15.
	var rootSelf, leafSelf, rootTotal, leafTotal int64 = -1, -1, -1, -1
	mainId := city.CH64([]byte("main"))
	workId := city.CH64([]byte("work"))
	for _, n := range tree {
		if len(n.ValueArrTuple) != 1 {
			t.Fatalf("node value len: %+v", n)
		}
		switch n.Field2 { // funcId
		case mainId:
			rootSelf, rootTotal = n.ValueArrTuple[0].FirstValueInt64, n.ValueArrTuple[0].SecondValueInt64
		case workId:
			leafSelf, leafTotal = n.ValueArrTuple[0].FirstValueInt64, n.ValueArrTuple[0].SecondValueInt64
		}
	}
	if rootTotal != 15 || rootSelf != 0 {
		t.Fatalf("root total/self = %d/%d, want 15/0", rootTotal, rootSelf)
	}
	if leafTotal != 15 || leafSelf != 15 {
		t.Fatalf("leaf total/self = %d/%d, want 15/15", leafTotal, leafSelf)
	}
}

func TestSliceOTLPProfileRoundTrips(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds", "main")
	f0 := dict.FunctionTable().AppendEmpty()
	f0.SetNameStrindex(3)
	l0 := dict.LocationTable().AppendEmpty()
	l0.Lines().AppendEmpty().SetFunctionIndex(0)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)

	rp := profs.ResourceProfiles().AppendEmpty()
	rp.Resource().Attributes().PutStr("service.name", "svc")
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(3)

	b, err := sliceOTLPProfile(p, dict)
	if err != nil {
		t.Fatalf("slice: %v", err)
	}

	req := pprofileotlp.NewExportRequest()
	if err := req.UnmarshalProto(b); err != nil {
		t.Fatalf("unmarshal slice: %v", err)
	}
	rps := req.Profiles().ResourceProfiles()
	if rps.Len() != 1 {
		t.Fatalf("resource profiles: %d", rps.Len())
	}
	gotP := rps.At(0).ScopeProfiles().At(0).Profiles().At(0)
	if gotP.Samples().Len() != 1 || gotP.Samples().At(0).Values().At(0) != 3 {
		t.Fatalf("sample not preserved")
	}
	// dictionary carried across so frame name resolves
	if names := stackFuncNames(req.Profiles().Dictionary(), gotP); len(names[0]) != 1 || names[0][0] != "main" {
		t.Fatalf("dict not preserved, names=%v", names)
	}
	assertZeroEntries(t, req.Profiles().Dictionary())
}

// assertZeroEntries asserts that every dictionary table is present and starts
// with its zero value, as OTLP profiles require of index 0 ("not set").
func assertZeroEntries(t *testing.T, d pprofile.ProfilesDictionary) {
	t.Helper()
	if d.StringTable().Len() == 0 || d.StringTable().At(0) != "" {
		t.Fatalf("string_table[0] is not \"\"")
	}
	if d.FunctionTable().Len() == 0 {
		t.Fatalf("function_table is empty")
	}
	if f := d.FunctionTable().At(0); f.NameStrindex() != 0 || f.SystemNameStrindex() != 0 ||
		f.FilenameStrindex() != 0 || f.StartLine() != 0 {
		t.Fatalf("function_table[0] is not the zero value")
	}
	if d.MappingTable().Len() == 0 || !d.MappingTable().At(0).Equal(pprofile.NewMapping()) {
		t.Fatalf("mapping_table[0] is not the zero value")
	}
	if d.LocationTable().Len() == 0 || !d.LocationTable().At(0).Equal(pprofile.NewLocation()) {
		t.Fatalf("location_table[0] is not the zero value")
	}
	if d.StackTable().Len() == 0 || !d.StackTable().At(0).Equal(pprofile.NewStack()) {
		t.Fatalf("stack_table[0] is not the zero value")
	}
	if d.AttributeTable().Len() == 0 || !d.AttributeTable().At(0).Equal(pprofile.NewKeyValueAndUnit()) {
		t.Fatalf("attribute_table[0] is not the zero value")
	}
	if d.LinkTable().Len() == 0 || !d.LinkTable().At(0).Equal(pprofile.NewLink()) {
		t.Fatalf("link_table[0] is not the zero value")
	}
}

// A dictionary that already starts every table with its zero value keeps
// "not set" references at 0, and the slice carries one zero entry per table.
func TestSliceOTLPProfileKeepsZeroEntries(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds", "main", "decoy")
	dict.FunctionTable().AppendEmpty()
	dict.MappingTable().AppendEmpty()
	dict.LocationTable().AppendEmpty()
	dict.StackTable().AppendEmpty()
	dict.AttributeTable().AppendEmpty()
	dict.LinkTable().AppendEmpty()
	dict.FunctionTable().AppendEmpty().SetNameStrindex(4) // 1: decoy
	dict.FunctionTable().AppendEmpty().SetNameStrindex(3) // 2: main
	loc := dict.LocationTable().AppendEmpty()             // 1: no mapping
	loc.Lines().AppendEmpty().SetFunctionIndex(2)
	dict.StackTable().AppendEmpty().LocationIndices().Append(1) // 1

	p := profs.ResourceProfiles().AppendEmpty().ScopeProfiles().AppendEmpty().Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(1)
	s.Values().Append(7)

	b, err := sliceOTLPProfile(p, dict)
	if err != nil {
		t.Fatalf("slice: %v", err)
	}
	req := pprofileotlp.NewExportRequest()
	if err := req.UnmarshalProto(b); err != nil {
		t.Fatalf("unmarshal slice: %v", err)
	}
	pd := req.Profiles().Dictionary()
	pp := req.Profiles().ResourceProfiles().At(0).ScopeProfiles().At(0).Profiles().At(0)
	assertZeroEntries(t, pd)
	validatePrunedIndices(t, pd, pp)

	// One zero entry per table plus the referenced entries; the decoy is dropped.
	got := [7]int{pd.StringTable().Len(), pd.FunctionTable().Len(), pd.LocationTable().Len(),
		pd.MappingTable().Len(), pd.StackTable().Len(), pd.AttributeTable().Len(), pd.LinkTable().Len()}
	if want := [7]int{4, 2, 2, 1, 2, 1, 1}; got != want {
		t.Fatalf("table lengths str/func/loc/map/stack/attr/link = %v, want %v", got, want)
	}
	if mi := pd.LocationTable().At(1).MappingIndex(); mi != 0 {
		t.Fatalf("location without mapping has mapping index %d, want 0", mi)
	}
	if li := pp.Samples().At(0).LinkIndex(); li != 0 {
		t.Fatalf("sample without link has link index %d, want 0", li)
	}
	if names := stackFuncNames(pd, pp); len(names[0]) != 1 || names[0][0] != "main" {
		t.Fatalf("names = %v, want [[main]]", names)
	}
}

func TestBuildOTLPTreeUnsymbolizedFallback(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds")

	// location with no lines, address only, no mapping build id
	l0 := dict.LocationTable().AppendEmpty()
	l0.SetAddress(0x1234)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)

	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(7)

	functions, _, _ := buildOTLPTree(p, newOTLPFrameNamer(dict))
	found := false
	for _, f := range functions {
		if f.ValueStr == "+0x1234" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected +0x1234 fallback, got %+v", functions)
	}
}

// stackFuncNames resolves, per sample, the function names along its stack via
// stack -> locations -> first line -> function -> name, through the given dict.
func stackFuncNames(dict pprofile.ProfilesDictionary, p pprofile.Profile) [][]string {
	st := dict.StringTable()
	var res [][]string
	for si := 0; si < p.Samples().Len(); si++ {
		s := p.Samples().At(si)
		var names []string
		idx := s.StackIndex()
		if idx >= 0 && int(idx) < dict.StackTable().Len() {
			li := dict.StackTable().At(int(idx)).LocationIndices()
			for k := 0; k < li.Len(); k++ {
				loc := dict.LocationTable().At(int(li.At(k)))
				if loc.Lines().Len() > 0 {
					fi := loc.Lines().At(0).FunctionIndex()
					names = append(names, strAt(st, dict.FunctionTable().At(int(fi)).NameStrindex()))
				}
			}
		}
		res = append(res, names)
	}
	return res
}

// validatePrunedIndices asserts every table index in the decoded request is
// in-range for its (pruned) table — catches any dropped/mis-remapped reference.
func validatePrunedIndices(t *testing.T, dict pprofile.ProfilesDictionary, p pprofile.Profile) {
	t.Helper()
	nStr, nFunc, nLoc, nMap := dict.StringTable().Len(), dict.FunctionTable().Len(), dict.LocationTable().Len(), dict.MappingTable().Len()
	nStack, nAttr, nLink := dict.StackTable().Len(), dict.AttributeTable().Len(), dict.LinkTable().Len()
	inStr := func(i int32) bool { return i >= 0 && int(i) < nStr }
	for i := 0; i < dict.FunctionTable().Len(); i++ {
		f := dict.FunctionTable().At(i)
		if !inStr(f.NameStrindex()) || !inStr(f.SystemNameStrindex()) || !inStr(f.FilenameStrindex()) {
			t.Fatalf("function %d strindex out of range (nStr=%d)", i, nStr)
		}
	}
	for i := 0; i < dict.MappingTable().Len(); i++ {
		m := dict.MappingTable().At(i)
		if !inStr(m.FilenameStrindex()) {
			t.Fatalf("mapping %d filename strindex out of range", i)
		}
		for k := 0; k < m.AttributeIndices().Len(); k++ {
			if a := m.AttributeIndices().At(k); a < 0 || int(a) >= nAttr {
				t.Fatalf("mapping %d attr idx %d out of range (nAttr=%d)", i, a, nAttr)
			}
		}
	}
	for i := 0; i < dict.LocationTable().Len(); i++ {
		l := dict.LocationTable().At(i)
		if mi := l.MappingIndex(); mi >= 0 && int(mi) >= nMap {
			t.Fatalf("location %d mapping idx out of range (nMap=%d)", i, nMap)
		}
		for k := 0; k < l.Lines().Len(); k++ {
			if fi := l.Lines().At(k).FunctionIndex(); fi < 0 || int(fi) >= nFunc {
				t.Fatalf("location %d line func idx out of range (nFunc=%d)", i, nFunc)
			}
		}
		for k := 0; k < l.AttributeIndices().Len(); k++ {
			if a := l.AttributeIndices().At(k); a < 0 || int(a) >= nAttr {
				t.Fatalf("location %d attr idx out of range", i)
			}
		}
	}
	for i := 0; i < dict.StackTable().Len(); i++ {
		li := dict.StackTable().At(i).LocationIndices()
		for k := 0; k < li.Len(); k++ {
			if l := li.At(k); l < 0 || int(l) >= nLoc {
				t.Fatalf("stack %d loc idx out of range (nLoc=%d)", i, nLoc)
			}
		}
	}
	for i := 0; i < dict.AttributeTable().Len(); i++ {
		a := dict.AttributeTable().At(i)
		if !inStr(a.KeyStrindex()) || !inStr(a.UnitStrindex()) {
			t.Fatalf("attribute %d strindex out of range", i)
		}
	}
	if !inStr(p.SampleType().TypeStrindex()) || !inStr(p.SampleType().UnitStrindex()) ||
		!inStr(p.PeriodType().TypeStrindex()) || !inStr(p.PeriodType().UnitStrindex()) {
		t.Fatalf("profile sample/period strindex out of range")
	}
	for k := 0; k < p.AttributeIndices().Len(); k++ {
		if a := p.AttributeIndices().At(k); a < 0 || int(a) >= nAttr {
			t.Fatalf("profile attr idx out of range")
		}
	}
	for si := 0; si < p.Samples().Len(); si++ {
		s := p.Samples().At(si)
		if idx := s.StackIndex(); idx < 0 || int(idx) >= nStack {
			t.Fatalf("sample %d stack idx out of range (nStack=%d)", si, nStack)
		}
		if idx := s.LinkIndex(); idx >= 0 && int(idx) >= nLink {
			t.Fatalf("sample %d link idx out of range (nLink=%d)", si, nLink)
		}
		for k := 0; k < s.AttributeIndices().Len(); k++ {
			if a := s.AttributeIndices().At(k); a < 0 || int(a) >= nAttr {
				t.Fatalf("sample %d attr idx out of range", si)
			}
		}
	}
}

func TestSliceOTLPProfilePrunesAndRoundTrips(t *testing.T) {
	src := pprofile.NewProfiles()
	dict := src.Dictionary()
	// strings: 0="" 1=cpu 2=nanoseconds 3=main 4=app.go 5=worker 6=lib.so
	// 7=thread 8=count 9=DECOY_STRING 10=decoyFunc
	dict.StringTable().Append("", "cpu", "nanoseconds", "main", "app.go", "worker",
		"lib.so", "thread", "count", "DECOY_STRING", "decoyFunc")

	// functions: f0=main/app.go, f1=worker, f2=decoy (unreferenced)
	f0 := dict.FunctionTable().AppendEmpty()
	f0.SetNameStrindex(3)
	f0.SetFilenameStrindex(4)
	f1 := dict.FunctionTable().AppendEmpty()
	f1.SetNameStrindex(5)
	fDecoy := dict.FunctionTable().AppendEmpty()
	fDecoy.SetNameStrindex(10)

	// attributes: 0=loc,1=mapping,2=profile,3=sample,4=decoy
	mkAttr := func(key, unit int32, val string) {
		a := dict.AttributeTable().AppendEmpty()
		a.SetKeyStrindex(key)
		a.SetUnitStrindex(unit)
		a.Value().SetStr(val)
	}
	mkAttr(7, 8, "loc-attr")    // 0
	mkAttr(7, 8, "map-attr")    // 1
	mkAttr(7, 8, "prof-attr")   // 2
	mkAttr(7, 8, "sample-attr") // 3
	mkAttr(9, 9, "decoy-attr")  // 4 (unreferenced)

	// mappings: m0=lib.so w/ attr1, m1=decoy
	m0 := dict.MappingTable().AppendEmpty()
	m0.SetFilenameStrindex(6)
	m0.AttributeIndices().Append(1)
	mDecoy := dict.MappingTable().AppendEmpty()
	mDecoy.SetFilenameStrindex(9)

	// locations: loc0=main(mapping0, attr0), loc1=worker, loc2=decoy
	loc0 := dict.LocationTable().AppendEmpty()
	loc0.SetMappingIndex(0)
	loc0.Lines().AppendEmpty().SetFunctionIndex(0)
	loc0.AttributeIndices().Append(0)
	loc1 := dict.LocationTable().AppendEmpty()
	loc1.Lines().AppendEmpty().SetFunctionIndex(1)
	locDecoy := dict.LocationTable().AppendEmpty()
	locDecoy.Lines().AppendEmpty().SetFunctionIndex(2)

	// links: link0 referenced, link1 decoy
	l0 := dict.LinkTable().AppendEmpty()
	l0.SetTraceID(pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	l0.SetSpanID(pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8})
	dict.LinkTable().AppendEmpty() // decoy

	// stack: leaf worker(loc1) -> main(loc0)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(1, 0)
	dict.StackTable().AppendEmpty() // decoy stack

	rp := src.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	p.PeriodType().SetTypeStrindex(1)
	p.PeriodType().SetUnitStrindex(2)
	p.AttributeIndices().Append(2) // profile attr
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.AttributeIndices().Append(3) // sample attr
	s.SetLinkIndex(0)
	s.Values().Append(42)

	pruned, err := sliceOTLPProfile(p, dict)
	if err != nil {
		t.Fatalf("slice: %v", err)
	}

	// whole-dict slice (old behavior) for size comparison
	whole := pprofile.NewProfiles()
	dict.CopyTo(whole.Dictionary())
	wrp := whole.ResourceProfiles().AppendEmpty()
	wsp := wrp.ScopeProfiles().AppendEmpty()
	p.CopyTo(wsp.Profiles().AppendEmpty())
	wholeBytes, err := pprofileotlp.NewExportRequestFromProfiles(whole).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	if len(pruned) >= len(wholeBytes) {
		t.Fatalf("pruned (%d) not smaller than whole (%d)", len(pruned), len(wholeBytes))
	}

	req := pprofileotlp.NewExportRequest()
	if err := req.UnmarshalProto(pruned); err != nil {
		t.Fatalf("unmarshal pruned: %v", err)
	}
	pd := req.Profiles().Dictionary()
	pp := req.Profiles().ResourceProfiles().At(0).ScopeProfiles().At(0).Profiles().At(0)

	// structural validity
	validatePrunedIndices(t, pd, pp)

	// decoy absence
	for i := 0; i < pd.StringTable().Len(); i++ {
		if str := pd.StringTable().At(i); str == "DECOY_STRING" || str == "decoyFunc" {
			t.Fatalf("decoy string %q leaked into pruned dict", str)
		}
	}
	// The source's entry 0s hold data (a producer predating the zero-entry
	// rule), so each referenced one gets its own index after the zero entry.
	if pd.FunctionTable().Len() != 3 {
		t.Fatalf("pruned FunctionTable len=%d, want 3 (zero + 2, decoy dropped)", pd.FunctionTable().Len())
	}
	if pd.MappingTable().Len() != 2 {
		t.Fatalf("pruned MappingTable len=%d, want 2 (zero + 1, decoy dropped)", pd.MappingTable().Len())
	}
	if pd.LinkTable().Len() != 2 {
		t.Fatalf("pruned LinkTable len=%d, want 2 (zero + 1)", pd.LinkTable().Len())
	}
	if pd.AttributeTable().Len() != 5 {
		t.Fatalf("pruned AttributeTable len=%d, want 5 (zero + 4)", pd.AttributeTable().Len())
	}
	assertZeroEntries(t, pd)
	// The sample's link was the source's entry 0, which holds data: it must
	// still resolve to that link, not to "not set".
	if l := pd.LinkTable().At(int(pp.Samples().At(0).LinkIndex())); l.TraceID()[0] != 1 {
		t.Fatalf("sample link not preserved: %v", l.TraceID())
	}

	// functional equivalence: stack function names identical source vs pruned
	want := stackFuncNames(dict, p)
	got := stackFuncNames(pd, pp)
	if len(got) != len(want) || len(got[0]) != len(want[0]) {
		t.Fatalf("stack shape differs: want %+v got %+v", want, got)
	}
	for i := range want[0] {
		if got[0][i] != want[0][i] {
			t.Fatalf("frame %d name: want %q got %q", i, want[0][i], got[0][i])
		}
	}
	if got[0][0] != "worker" || got[0][1] != "main" {
		t.Fatalf("resolved names wrong: %+v", got[0])
	}

	// sample value preserved
	if pp.Samples().At(0).Values().At(0) != 42 {
		t.Fatalf("sample value not preserved")
	}

	// mapping filename still resolves through pruned dict
	mi := pd.LocationTable().At(int(pd.StackTable().At(int(pp.Samples().At(0).StackIndex())).LocationIndices().At(1))).MappingIndex()
	if strAt(pd.StringTable(), pd.MappingTable().At(int(mi)).FilenameStrindex()) != "lib.so" {
		t.Fatalf("mapping filename not preserved")
	}

	// a referenced attribute key resolves
	if strAt(pd.StringTable(), pd.AttributeTable().At(int(pp.AttributeIndices().At(0))).KeyStrindex()) != "thread" {
		t.Fatalf("profile attribute key not preserved")
	}
}

// An unsymbolized native frame carries no Line/Function, but its Location does
// point at a Mapping whose filename identifies the binary the offset belongs to.
// The name must include that filename so frames from different binaries stay
// distinguishable (and readable) in the flamegraph.
func TestBuildOTLPTreeUnsymbolizedUsesMappingFilename(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds", "/usr/bin/busybox")

	m0 := dict.MappingTable().AppendEmpty()
	m0.SetFilenameStrindex(3)

	// location with no lines: address + mapping only, as the eBPF profiler emits
	l0 := dict.LocationTable().AppendEmpty()
	l0.SetAddress(0x3107)
	l0.SetMappingIndex(0)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)

	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(7)

	functions, _, _ := buildOTLPTree(p, newOTLPFrameNamer(dict))
	const want = "/usr/bin/busybox+0x3107"
	for _, f := range functions {
		if f.ValueStr == want {
			return
		}
	}
	t.Fatalf("expected %q, got %+v", want, functions)
}

// buildIDFrameName builds a one-native-frame profile whose mapping carries the
// given build-id attributes, in the given order, and returns the frame name
// buildOTLPTree produced for it.
func buildIDFrameName(t *testing.T, filename string, buildAttrs [][2]string) string {
	t.Helper()
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	st := dict.StringTable()
	add := func(s string) int32 { st.Append(s); return int32(st.Len() - 1) }
	add("")
	sCPU := add("cpu")
	sNs := add("nanoseconds")

	mp := dict.MappingTable().AppendEmpty()
	if filename != "" {
		mp.SetFilenameStrindex(add(filename))
	}
	for _, kv := range buildAttrs {
		k := add(kv[0])
		a := dict.AttributeTable().AppendEmpty()
		a.SetKeyStrindex(k)
		a.Value().SetStr(kv[1])
		mp.AttributeIndices().Append(int32(dict.AttributeTable().Len() - 1))
	}

	l0 := dict.LocationTable().AppendEmpty()
	l0.SetAddress(0x1234)
	l0.SetMappingIndex(0)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)

	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(sCPU)
	p.SampleType().SetUnitStrindex(sNs)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(1)

	functions, _, _ := buildOTLPTree(p, newOTLPFrameNamer(dict))
	if len(functions) != 1 {
		t.Fatalf("expected 1 function, got %+v", functions)
	}
	return functions[0].ValueStr
}

func TestFrameNameBuildID(t *testing.T) {
	const gnu = "process.executable.build_id.gnu"
	const goID = "process.executable.build_id.go"
	const htl = "process.executable.build_id.htlhash"

	tests := []struct {
		name     string
		filename string
		attrs    [][2]string
		want     string
	}{
		{
			name:     "gnu build id is appended, truncated to 8 chars",
			filename: "libc.so.6",
			attrs:    [][2]string{{gnu, "a3f2c1d4e5b6a7b8c9d0e1f2a3b4c5d6e7f8a9b0"}},
			want:     "libc.so.6@a3f2c1d4+0x1234",
		},
		{
			name:     "gnu wins over go and htlhash regardless of attribute order",
			filename: "libc.so.6",
			attrs: [][2]string{
				{htl, "cccccccccccccccc"},
				{goID, "bbbbbbbbbbbbbbbb"},
				{gnu, "aaaaaaaaaaaaaaaa"},
			},
			want: "libc.so.6@aaaaaaaa+0x1234",
		},
		{
			name:     "go build id used when gnu absent",
			filename: "server",
			attrs:    [][2]string{{htl, "cccccccccccccccc"}, {goID, "bbbbbbbbbbbbbbbb"}},
			want:     "server@bbbbbbbb+0x1234",
		},
		{
			name:     "htlhash used as last resort",
			filename: "server",
			attrs:    [][2]string{{htl, "cccccccccccccccc"}},
			want:     "server@cccccccc+0x1234",
		},
		{
			name:     "no build id keeps the plain binary+offset form",
			filename: "busybox",
			attrs:    nil,
			want:     "busybox+0x1234",
		},
		{
			name:     "empty build id value is ignored",
			filename: "busybox",
			attrs:    [][2]string{{gnu, ""}},
			want:     "busybox+0x1234",
		},
		{
			name:     "short build id is not padded",
			filename: "busybox",
			attrs:    [][2]string{{gnu, "abc"}},
			want:     "busybox@abc+0x1234",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := buildIDFrameName(t, tt.filename, tt.attrs); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// metaForAttrs runs extractOTLPMeta over a profile carrying the given resource
// and scope attributes, and returns the resolved metadata.
func metaForAttrs(resAttrs, scopeAttrs map[string]string) otlpProfileMeta {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds")

	rp := profs.ResourceProfiles().AppendEmpty()
	for k, v := range resAttrs {
		rp.Resource().Attributes().PutStr(k, v)
	}
	sp := rp.ScopeProfiles().AppendEmpty()
	for k, v := range scopeAttrs {
		sp.Scope().Attributes().PutStr(k, v)
	}
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)

	return extractOTLPMeta(rp.Resource(), sp.Scope(), p, dict)
}

func TestExtractOTLPMetaServiceNameFallback(t *testing.T) {
	tests := []struct {
		name  string
		attrs map[string]string
		want  string
	}{
		{
			name:  "explicit service.name wins",
			attrs: map[string]string{"service.name": "checkout", "process.executable.name": "python3.12"},
			want:  "checkout",
		},
		{
			// The eBPF profiler sets service.name only for APM-linked processes,
			// so this is the common case for whole-machine profiling.
			name:  "falls back to process.executable.name",
			attrs: map[string]string{"process.executable.name": "python3.12", "process.pid": "1234"},
			want:  "python3.12",
		},
		{
			name: "k8s.deployment.name outranks process.executable.name",
			attrs: map[string]string{
				"k8s.deployment.name":     "web",
				"process.executable.name": "python3.12",
			},
			want: "web",
		},
		{
			name:  "faas.name outranks k8s.deployment.name",
			attrs: map[string]string{"faas.name": "handler", "k8s.deployment.name": "web"},
			want:  "handler",
		},
		{
			name:  "empty service.name falls through to the next candidate",
			attrs: map[string]string{"service.name": "", "process.executable.name": "busybox"},
			want:  "busybox",
		},
		{
			name:  "no candidate at all keeps unknown_service",
			attrs: map[string]string{"process.pid": "1234"},
			want:  "unknown_service",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := metaForAttrs(tt.attrs, nil).ServiceName; got != tt.want {
				t.Fatalf("ServiceName = %q, want %q", got, tt.want)
			}
		})
	}
}

// The attribute the service name was derived from must still be queryable as a
// tag; only service.name itself is consumed into the ServiceName field.
func TestExtractOTLPMetaKeepsFallbackAttributeAsTag(t *testing.T) {
	meta := metaForAttrs(map[string]string{"process.executable.name": "python3.12"}, nil)
	for _, tag := range meta.Tags {
		if tag.Str1 == "process.executable.name" && tag.Str2 == "python3.12" {
			return
		}
	}
	t.Fatalf("process.executable.name missing from tags: %+v", meta.Tags)
}

// Resource attributes outrank scope attributes for every candidate key. This is
// a behaviour change: the previous code assigned ServiceName while ranging over
// resource attributes and then again over scope attributes, so a scope-level
// service.name silently overwrote the resource's. Resource identifies the entity
// producing the telemetry, scope identifies the instrumentation library inside
// it, so the resource is the one that names the service.
func TestExtractOTLPMetaResourceOutranksScope(t *testing.T) {
	tests := []struct {
		name       string
		resAttrs   map[string]string
		scopeAttrs map[string]string
		want       string
	}{
		{
			name:       "same key on both, resource wins",
			resAttrs:   map[string]string{"service.name": "checkout"},
			scopeAttrs: map[string]string{"service.name": "otel-instrumentation"},
			want:       "checkout",
		},
		{
			name:       "key empty on resource falls through to scope",
			resAttrs:   map[string]string{"service.name": ""},
			scopeAttrs: map[string]string{"service.name": "checkout"},
			want:       "checkout",
		},
		{
			name:       "key absent from resource falls through to scope",
			resAttrs:   map[string]string{"process.pid": "1234"},
			scopeAttrs: map[string]string{"service.name": "checkout"},
			want:       "checkout",
		},
		{
			// Priority runs over the key list first, then over resource before
			// scope: a lower-priority key on the resource must not beat a
			// higher-priority key that only the scope carries.
			name:       "higher-priority key on scope beats lower-priority key on resource",
			resAttrs:   map[string]string{"process.executable.name": "python3.12"},
			scopeAttrs: map[string]string{"service.name": "checkout"},
			want:       "checkout",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := metaForAttrs(tt.resAttrs, tt.scopeAttrs).ServiceName; got != tt.want {
				t.Fatalf("ServiceName = %q, want %q", got, tt.want)
			}
		})
	}
}

// Profiles stringify a non-string candidate attribute rather than ignoring it.
//
// This is a deliberate difference from the traces path, which reads candidates
// with GetStringValue() and so sees a non-string value as absent. Both signals
// share the key list and the resolution order (resolveOTLPServiceName); only the
// lookup differs, because each reads the attribute representation its own decoder
// produced. Pinning it here so the divergence is a documented decision rather
// than something a later reader has to rediscover.
func TestExtractOTLPMetaStringifiesNonStringCandidate(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds")

	rp := profs.ResourceProfiles().AppendEmpty()
	rp.Resource().Attributes().PutInt("process.executable.name", 1234)
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)

	if got := extractOTLPMeta(rp.Resource(), sp.Scope(), p, dict).ServiceName; got != "1234" {
		t.Fatalf("ServiceName = %q, want %q", got, "1234")
	}
}

// A location whose mapping index falls outside the mapping table still yields a
// usable, mergeable name: the offset alone, with no binary in front of it.
func TestFrameNameOutOfRangeMappingKeepsOffset(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	dict.StringTable().Append("", "cpu", "nanoseconds")

	loc := dict.LocationTable().AppendEmpty()
	loc.SetAddress(0x1234)
	loc.SetMappingIndex(7) // mapping table is empty
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)

	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(1)

	functions, _, _ := buildOTLPTree(p, newOTLPFrameNamer(dict))
	const want = "+0x1234"
	for _, f := range functions {
		if f.ValueStr == want {
			return
		}
	}
	t.Fatalf("expected %q, got %+v", want, functions)
}

// A location that has a Line but whose function name resolves empty falls
// through to the mapping fallback rather than naming the frame "".
func TestFrameNameEmptyFunctionNameFallsBackToMapping(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	st := dict.StringTable()
	add := func(s string) int32 { st.Append(s); return int32(st.Len() - 1) }
	add("")
	add("cpu")
	add("nanoseconds")
	sBin := add("/usr/bin/busybox")

	dict.FunctionTable().AppendEmpty() // NameStrindex 0 -> ""
	mp := dict.MappingTable().AppendEmpty()
	mp.SetFilenameStrindex(sBin)

	loc := dict.LocationTable().AppendEmpty()
	loc.SetAddress(0x99)
	loc.SetMappingIndex(0)
	loc.Lines().AppendEmpty().SetFunctionIndex(0)
	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(0)

	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.Values().Append(1)

	functions, _, _ := buildOTLPTree(p, newOTLPFrameNamer(dict))
	const want = "/usr/bin/busybox+0x99"
	for _, f := range functions {
		if f.ValueStr == want {
			return
		}
	}
	t.Fatalf("expected %q, got %+v", want, functions)
}

// TestBuildOTLPTreeTimestampsOnly covers samples that carry only
// timestamps_unix_nano and no values, as the OpenTelemetry eBPF profiler emits
// for CPU samples: each timestamp is one observation.
func TestBuildOTLPTreeTimestampsOnly(t *testing.T) {
	profs := pprofile.NewProfiles()
	dict := profs.Dictionary()
	st := dict.StringTable()
	st.Append("", "samples", "count", "main", "work") // 3=main, 4=work

	f0 := dict.FunctionTable().AppendEmpty()
	f0.SetNameStrindex(3)
	f1 := dict.FunctionTable().AppendEmpty()
	f1.SetNameStrindex(4)

	l0 := dict.LocationTable().AppendEmpty()
	l0.Lines().AppendEmpty().SetFunctionIndex(0)
	l1 := dict.LocationTable().AppendEmpty()
	l1.Lines().AppendEmpty().SetFunctionIndex(1)

	stk := dict.StackTable().AppendEmpty()
	stk.LocationIndices().Append(1, 0)

	rp := profs.ResourceProfiles().AppendEmpty()
	sp := rp.ScopeProfiles().AppendEmpty()
	p := sp.Profiles().AppendEmpty()
	p.SampleType().SetTypeStrindex(1)
	p.SampleType().SetUnitStrindex(2)
	s := p.Samples().AppendEmpty()
	s.SetStackIndex(0)
	s.TimestampsUnixNano().Append(100, 200, 300) // no values: 3 observations

	_, tree, valuesAgg := buildOTLPTree(p, newOTLPFrameNamer(dict))

	if len(valuesAgg) != 1 || valuesAgg[0].ValueInt64 != 3 || valuesAgg[0].ValueInt32 != 1 {
		t.Fatalf("valuesAgg: %+v", valuesAgg)
	}
	workId := city.CH64([]byte("work"))
	for _, n := range tree {
		if n.Field2 == workId {
			if got := n.ValueArrTuple[0]; got.FirstValueInt64 != 3 || got.SecondValueInt64 != 3 {
				t.Fatalf("leaf self/total = %d/%d, want 3/3", got.FirstValueInt64, got.SecondValueInt64)
			}
			return
		}
	}
	t.Fatalf("leaf node not found: %+v", tree)
}
