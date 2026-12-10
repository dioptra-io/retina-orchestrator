// Copyright (c) 2025 Sorbonne Université
// SPDX-License-Identifier: MIT
package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"os/signal"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/dioptra-io/retina-commons/v2/model"
	wire "github.com/dioptra-io/retina-commons/v2/wire/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Coverage is ~99%: the only uncovered branch is NewScheduler's
// `newRandomizer` error path, unreachable — indices is guaranteed
// non-empty by the `len(v4pds) == 0 && len(v6pds) == 0` guard directly
// above it.

// -- helpers ------------------------------------------------------------------

func writeSchedulerPDFile(t *testing.T, pds []*wire.ProbingDirective) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "pds-*.jsonl")
	if err != nil {
		t.Fatalf("cannot create temp file: %v", err)
	}
	for _, pd := range pds {
		b, err := protojson.Marshal(pd)
		if err != nil {
			t.Fatalf("cannot marshal directive: %v", err)
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			t.Fatalf("cannot write to temp file: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close temp file: %v", err)
	}
	return f.Name()
}

// makePD/makePDV4/makePDV6 return *wire.ProbingDirective (not *model) since
// their only use is being written to a file and read back through
// forEachPD — no need to round-trip through model's net.IP/uint8 typing
// for that. DestinationAddress is required now: model.ProbingDirectiveFromProto
// (called inside forEachPD) rejects an empty one, unlike the old api.ProbingDirective.
func makePD(id uint64) *wire.ProbingDirective {
	return &wire.ProbingDirective{ProbingDirectiveId: id, IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"}
}

//nolint:unparam // id is always 1 in current tests but is a meaningful parameter
func makePDV4(id uint64) *wire.ProbingDirective {
	return &wire.ProbingDirective{ProbingDirectiveId: id, IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"}
}

//nolint:unparam // id is always 1 in current tests but is a meaningful parameter
func makePDV6(id uint64) *wire.ProbingDirective {
	return &wire.ProbingDirective{ProbingDirectiveId: id, IpVersion: wire.IPVersion_IP_VERSION_IPV6, DestinationAddress: "2001:db8::1"}
}

// makeFIEFull/makeFIETimeout return *model.ForwardingInfoElement, since
// they're passed directly to UpdateFromFIE — a plain in-memory function
// call that reads struct fields directly, with no ToProto/FromProto
// conversion involved. Unlike the PD helpers above, no required-field
// validation applies here, so these stay minimal, matching the originals.

// makeFIEFull creates a FIE with both near and far replies — considered yielding.
func makeFIEFull(id uint64, near, far net.IP) *model.ForwardingInfoElement {
	return &model.ForwardingInfoElement{
		ProbingDirectiveID: id,
		NearInfo:           &model.Info{ReplyAddress: near},
		FarInfo:            &model.Info{ReplyAddress: far},
	}
}

// makeFIETimeout creates a FIE with no replies — considered a miss.
func makeFIETimeout(id uint64) *model.ForwardingInfoElement {
	return &model.ForwardingInfoElement{ProbingDirectiveID: id}
}

func newTestSchedulerConfig(t *testing.T, pds []*wire.ProbingDirective) *SchedulerConfig {
	t.Helper()
	// Split pds by IP version for the two-file approach.
	var v4pds, v6pds []*wire.ProbingDirective
	for _, pd := range pds {
		if pd.IpVersion == wire.IPVersion_IP_VERSION_IPV6 {
			v6pds = append(v6pds, pd)
		} else {
			v4pds = append(v4pds, pd)
		}
	}
	// ActiveSetSize * 2 ensures all PDs go into the active set regardless of
	// protocol split — halfActive = len(pds), so all PDs from each file are active.
	return &SchedulerConfig{
		Seed:                       42,
		IssuanceRate:               1000.0,
		PDPathV4:                   writeSchedulerPDFile(t, v4pds),
		PDPathV6:                   writeSchedulerPDFile(t, v6pds),
		ImpactThreshold:            1.0,
		ActiveSetSize:              len(pds) * 2,
		ConsecutiveMissesThreshold: 100, // high threshold so tests don't trigger replacement unexpectedly
		MaxEvictions:               3,
	}
}

func newTestScheduler(t *testing.T, pds []*wire.ProbingDirective) *Scheduler {
	t.Helper()
	s, err := NewScheduler(newTestSchedulerConfig(t, pds), testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return s
}

// newTestSchedulerWithConfig creates a scheduler with explicit V4 file and config.
// V6 pool is empty — use newTestScheduler for mixed protocol tests.
//
//nolint:unparam // activeSetSize is always 1 in current tests but is a meaningful parameter
func newTestSchedulerWithConfig(t *testing.T, v4pds []*wire.ProbingDirective, activeSetSize, missingThreshold, maxEvictions int) *Scheduler {
	t.Helper()
	s, err := NewScheduler(&SchedulerConfig{
		Seed:                       42,
		IssuanceRate:               1000.0,
		PDPathV4:                   writeSchedulerPDFile(t, v4pds),
		ImpactThreshold:            1.0,
		ActiveSetSize:              activeSetSize,
		ConsecutiveMissesThreshold: missingThreshold,
		MaxEvictions:               maxEvictions,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return s
}

// diffInsertLine returns an insert-op line: a protojson PD plus "op":"insert".
func diffInsertLine(t *testing.T, pd *wire.ProbingDirective) []byte {
	t.Helper()
	b, err := protojson.Marshal(pd)
	if err != nil {
		t.Fatalf("cannot marshal directive: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		t.Fatalf("cannot unmarshal directive fields: %v", err)
	}
	fields["op"] = json.RawMessage(`"insert"`)
	out, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("cannot marshal insert line: %v", err)
	}
	return out
}

func diffRemoveLine(id uint64) []byte {
	return []byte(fmt.Sprintf(`{"op":"remove","probing_directive_id":%d}`, id))
}

func writeDiffFile(t *testing.T, lines [][]byte) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "pds-diff-*.jsonl")
	if err != nil {
		t.Fatalf("cannot create temp file: %v", err)
	}
	for _, line := range lines {
		if _, err := f.Write(append(line, '\n')); err != nil {
			t.Fatalf("cannot write to temp file: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close temp file: %v", err)
	}
	return f.Name()
}

// makeModelPD builds a *model.ProbingDirective as readPDDiff would.
//
//nolint:unparam // ipVersion is always IPv4 in current tests but is a meaningful parameter
func makeModelPD(t *testing.T, id uint64, agentID string, ipVersion wire.IPVersion, addr string) *model.ProbingDirective {
	t.Helper()
	pd, err := model.ProbingDirectiveFromProto(&wire.ProbingDirective{
		ProbingDirectiveId: id,
		AgentId:            agentID,
		IpVersion:          ipVersion,
		DestinationAddress: addr,
	})
	if err != nil {
		t.Fatalf("cannot build test directive: %v", err)
	}
	return &pd
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// -- NewScheduler -------------------------------------------------------------

func TestNewScheduler_InvalidRate(t *testing.T) {
	t.Parallel()
	for _, rate := range []float64{0, -1} {
		_, err := NewScheduler(&SchedulerConfig{
			Seed: 0, IssuanceRate: rate, PDPathV4: "irrelevant",
			ImpactThreshold: 1.0, ActiveSetSize: 1, ConsecutiveMissesThreshold: 3, MaxEvictions: 3,
		}, nil, testMetrics())
		if err == nil {
			t.Errorf("rate %v: expected error, got nil", rate)
		}
	}
}

func TestNewScheduler_BothFilesMissing(t *testing.T) {
	t.Parallel()
	_, err := NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0, PDPathV4: "/nonexistent/v4.jsonl", PDPathV6: "/nonexistent/v6.jsonl",
		ImpactThreshold: 1.0, ActiveSetSize: 1, ConsecutiveMissesThreshold: 3, MaxEvictions: 3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected error for missing files, got nil")
	}
}

func TestNewScheduler_EmptyFiles(t *testing.T) {
	t.Parallel()
	_, err := NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0,
		PDPathV4:                   writeSchedulerPDFile(t, nil),
		PDPathV6:                   writeSchedulerPDFile(t, nil),
		ActiveSetSize:              1,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected error for empty files, got nil")
	}
}

func TestNewScheduler_DuplicatePDID(t *testing.T) {
	t.Parallel()
	// Same PD ID in both V4 and V6 files should be rejected.
	_, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1.0,
		PDPathV4:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{makePDV4(1)}),
		PDPathV6:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{makePDV6(1)}),
		ActiveSetSize:              2,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected error for duplicate PD ID across V4 and V6 files, got nil")
	}
}

func TestNewScheduler_DuplicatePDIDWithinFile(t *testing.T) {
	t.Parallel()
	// Same PD ID appearing twice in the same file should be rejected.
	_, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1.0,
		PDPathV4:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{makePDV4(1), makePDV4(1)}),
		ActiveSetSize:              2,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected error for duplicate PD ID within V4 file, got nil")
	}
}

func TestNewScheduler_BadV6File(t *testing.T) {
	t.Parallel()
	_, err := NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0,
		PDPathV6:                   "/nonexistent/v6.jsonl",
		ActiveSetSize:              1,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected error for missing V6 file, got nil")
	}
}

func TestNewScheduler_V6UnusedPool(t *testing.T) {
	t.Parallel()
	// Three V6 PDs with ActiveSetSize=2: two active, one in unused pool.
	// This exercises ipVersionLabel("6") in the PDsUnusedTotal metric initialization.
	s, err := NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0,
		PDPathV6: writeSchedulerPDFile(t, []*wire.ProbingDirective{
			makePDV6(1),
			makePDV6(2),
			makePDV6(3),
		}),
		ActiveSetSize:              2,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s == nil {
		t.Fatal("expected non-nil scheduler")
	}
}

func TestNewScheduler_OnlyV4(t *testing.T) {
	t.Parallel()
	s, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1.0,
		PDPathV4:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{makePDV4(1)}),
		PDPathV6:                   "",
		ActiveSetSize:              1,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error with V4 only: %v", err)
	}
	if s == nil {
		t.Fatal("expected non-nil scheduler")
	}
}

func TestNewScheduler_OnlyV6(t *testing.T) {
	t.Parallel()
	s, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1.0,
		PDPathV4:                   "",
		PDPathV6:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{makePDV6(1)}),
		ActiveSetSize:              1,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error with V6 only: %v", err)
	}
	if s == nil {
		t.Fatal("expected non-nil scheduler")
	}
}

func TestNewScheduler_Valid(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1), makePD(2)})
	if s == nil {
		t.Fatal("expected non-nil scheduler")
	}
}

func TestNewScheduler_NilLogger(t *testing.T) {
	t.Parallel()
	s, err := NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0,
		PDPathV4:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{makePDV4(1)}),
		ActiveSetSize:              1,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, nil, testMetrics())
	if err != nil {
		t.Fatalf("unexpected error with nil logger: %v", err)
	}
	if s == nil {
		t.Fatal("expected non-nil scheduler")
	}
}

func TestNewScheduler_NilMetrics(t *testing.T) {
	t.Parallel()
	_, err := NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0, PDPathV4: "valid/path.jsonl",
		ImpactThreshold: 1.0, ActiveSetSize: 1, ConsecutiveMissesThreshold: 3, MaxEvictions: 3,
	}, testLogger(), nil)
	if err == nil {
		t.Fatal("expected error for nil metrics, got nil")
	}
}

// -- distributePDs -------------------------------------------------------------

func TestDistributePDs_BalancesAcrossAgents(t *testing.T) {
	t.Parallel()
	var pds []*model.ProbingDirective
	counts := map[string]int{"agent-a": 10, "agent-b": 2, "agent-c": 6}
	id := uint64(1)
	for agent, n := range counts {
		for range n {
			pds = append(pds, makeModelPD(t, id, agent, wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"))
			id++
		}
	}

	pdMap := make(map[uint64]*pdState)
	var indices []uint64
	unusedByAgent := make(map[string][2][]unusedPD)

	distributePDs(newLoadedPDs(t, pds), 6, pdMap, &indices, unusedByAgent, testLogger())

	activeByAgent := make(map[string]int)
	for _, ps := range pdMap {
		activeByAgent[ps.directive.AgentID]++
	}
	for agent := range counts {
		if activeByAgent[agent] != 2 {
			t.Errorf("agent %s: expected 2 active PDs, got %d", agent, activeByAgent[agent])
		}
	}
}

func TestDistributePDs_AgentBelowQuotaContributesAll(t *testing.T) {
	t.Parallel()
	pds := []*model.ProbingDirective{
		makeModelPD(t, 1, "agent-small", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"),
	}
	for i := uint64(2); i <= 11; i++ {
		pds = append(pds, makeModelPD(t, i, "agent-big", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"))
	}

	pdMap := make(map[uint64]*pdState)
	var indices []uint64
	unusedByAgent := make(map[string][2][]unusedPD)

	distributePDs(newLoadedPDs(t, pds), 6, pdMap, &indices, unusedByAgent, testLogger())

	activeByAgent := make(map[string]int)
	for _, ps := range pdMap {
		activeByAgent[ps.directive.AgentID]++
	}
	if activeByAgent["agent-small"] != 1 {
		t.Errorf("expected agent-small's single PD to be active, got %d", activeByAgent["agent-small"])
	}
	if activeByAgent["agent-big"] != 3 {
		t.Errorf("expected agent-big capped at quota 3, got %d", activeByAgent["agent-big"])
	}
	if len(pdMap) != 4 {
		t.Errorf("expected active set of 4, smaller than maxActive=6, got %d", len(pdMap))
	}
}

func TestDistributePDs_QuotaZeroLogsWarning(t *testing.T) {
	t.Parallel()
	pds := []*model.ProbingDirective{
		makeModelPD(t, 1, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"),
		makeModelPD(t, 2, "agent-b", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"),
		makeModelPD(t, 3, "agent-c", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"),
	}

	pdMap := make(map[uint64]*pdState)
	var indices []uint64
	unusedByAgent := make(map[string][2][]unusedPD)
	buf := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(buf, nil))

	distributePDs(newLoadedPDs(t, pds), 2, pdMap, &indices, unusedByAgent, logger)

	if len(pdMap) != 0 {
		t.Errorf("expected no active PDs with quota=0, got %d", len(pdMap))
	}
	if !strings.Contains(buf.String(), "Active set too small") {
		t.Errorf("expected a warning about quota=0, got logs: %q", buf.String())
	}
}

// -- forEachPD ------------------------------------------------------------------

func TestReadPDs_InvalidJSON(t *testing.T) {
	t.Parallel()
	f, err := os.CreateTemp(t.TempDir(), "pds-*.jsonl")
	if err != nil {
		t.Fatalf("cannot create temp file: %v", err)
	}
	if _, err := f.WriteString("not valid json\n"); err != nil {
		t.Fatalf("cannot write to temp file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close temp file: %v", err)
	}
	_, err = NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0, PDPathV4: f.Name(),
		ImpactThreshold: 1.0, ActiveSetSize: 1, ConsecutiveMissesThreshold: 3, MaxEvictions: 3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected unmarshal error for invalid JSON, got nil")
	}
}

func TestReadPDs_ScannerError(t *testing.T) {
	t.Parallel()
	f, err := os.CreateTemp(t.TempDir(), "pds-*.jsonl")
	if err != nil {
		t.Fatalf("cannot create temp file: %v", err)
	}
	// Write a line longer than the scanner's configured max (4 MiB, set in
	// scheduler.go's forEachPD to accommodate legitimately large directives —
	// raised from bufio.Scanner's 64 KiB default) to trigger scanner.Err().
	if _, err := f.Write(make([]byte, 4*1024*1024+1)); err != nil {
		t.Fatalf("cannot write to temp file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close temp file: %v", err)
	}
	_, err = NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0, PDPathV4: f.Name(),
		ImpactThreshold: 1.0, ActiveSetSize: 1, ConsecutiveMissesThreshold: 3, MaxEvictions: 3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected scanner error for oversized line, got nil")
	}
}

func TestReadPDs_SkipsBlankLines(t *testing.T) {
	t.Parallel()
	f, err := os.CreateTemp(t.TempDir(), "pds-*.jsonl")
	if err != nil {
		t.Fatalf("cannot create temp file: %v", err)
	}
	pd := makePDV4(1)
	b, _ := protojson.Marshal(pd)
	// Write blank line before and after a valid PD.
	if _, err := f.WriteString("\n"); err != nil {
		t.Fatalf("cannot write to temp file: %v", err)
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		t.Fatalf("cannot write to temp file: %v", err)
	}
	if _, err := f.WriteString("\n"); err != nil {
		t.Fatalf("cannot write to temp file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close temp file: %v", err)
	}
	s, err := NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0, PDPathV4: f.Name(),
		ImpactThreshold: 1.0, ActiveSetSize: 1, ConsecutiveMissesThreshold: 3, MaxEvictions: 3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(s.pdMap) != 1 {
		t.Errorf("expected 1 PD loaded, got %d", len(s.pdMap))
	}
}

// -- readPDDiff -----------------------------------------------------------------

func TestReadPDDiff_InsertAndRemove(t *testing.T) {
	t.Parallel()
	path := writeDiffFile(t, [][]byte{
		diffInsertLine(t, &wire.ProbingDirective{ProbingDirectiveId: 1, DestinationAddress: "192.0.2.1"}),
		diffRemoveLine(2),
	})

	toInsert, toRemove, skipped, err := readPDDiff(path, testLogger())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if skipped != 0 {
		t.Errorf("expected no skipped lines, got %d", skipped)
	}
	if len(toInsert) != 1 || toInsert[0].ProbingDirectiveID != 1 {
		t.Errorf("expected one inserted PD with ID 1, got %+v", toInsert)
	}
	if len(toRemove) != 1 || toRemove[0] != 2 {
		t.Errorf("expected one removed ID (2), got %v", toRemove)
	}
}

// TestReadPDDiff_DiscardsOpField makes explicit that DiscardUnknown tolerates
// the non-proto "op" field.
func TestReadPDDiff_DiscardsOpField(t *testing.T) {
	t.Parallel()
	path := writeDiffFile(t, [][]byte{
		diffInsertLine(t, &wire.ProbingDirective{ProbingDirectiveId: 1, DestinationAddress: "192.0.2.1"}),
	})
	toInsert, _, skipped, err := readPDDiff(path, testLogger())
	if err != nil || skipped != 0 || len(toInsert) != 1 {
		t.Fatalf("expected \"op\" to be discarded via DiscardUnknown, got inserts=%d skipped=%d err=%v",
			len(toInsert), skipped, err)
	}
}

// assertOneLineSkipped checks readPDDiff skips the single malformed line in
// path without failing the file or applying anything from it.
func assertOneLineSkipped(t *testing.T, path string) {
	t.Helper()
	toInsert, toRemove, skipped, err := readPDDiff(path, testLogger())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if skipped != 1 {
		t.Errorf("expected 1 skipped line, got %d", skipped)
	}
	if len(toInsert) != 0 || len(toRemove) != 0 {
		t.Errorf("expected nothing applied, got inserts=%v removes=%v", toInsert, toRemove)
	}
}

func TestReadPDDiff_UnknownOp(t *testing.T) {
	t.Parallel()
	assertOneLineSkipped(t, writeDiffFile(t, [][]byte{[]byte(`{"op":"replace","probing_directive_id":1}`)}))
}

func TestReadPDDiff_InvalidOpJSON(t *testing.T) {
	t.Parallel()
	assertOneLineSkipped(t, writeDiffFile(t, [][]byte{[]byte(`not valid json`)}))
}

// TestReadPDDiff_InvalidInsertDirective covers an insert that protojson
// accepts but model.ProbingDirectiveFromProto rejects (no destination_address).
func TestReadPDDiff_InvalidInsertDirective(t *testing.T) {
	t.Parallel()
	assertOneLineSkipped(t, writeDiffFile(t, [][]byte{
		diffInsertLine(t, &wire.ProbingDirective{ProbingDirectiveId: 1}), // no destination_address
	}))
}

// TestReadPDDiff_InvalidInsertProtojson covers protojson itself failing, via a
// type mismatch. DiscardUnknown also zero-values unknown enum strings, so a
// bad ip_version would not fail here.
func TestReadPDDiff_InvalidInsertProtojson(t *testing.T) {
	t.Parallel()
	assertOneLineSkipped(t, writeDiffFile(t, [][]byte{
		[]byte(`{"op":"insert","probing_directive_id":1,"destination_address":"192.0.2.1","agent_id":123}`),
	}))
}

// TestReadPDDiff_SkipsMalformedLineKeepsTheRest checks a bad line costs only
// itself, not the rest of the file.
func TestReadPDDiff_SkipsMalformedLineKeepsTheRest(t *testing.T) {
	t.Parallel()
	path := writeDiffFile(t, [][]byte{
		diffInsertLine(t, &wire.ProbingDirective{ProbingDirectiveId: 1, DestinationAddress: "192.0.2.1"}),
		[]byte(`not valid json`),
		diffRemoveLine(2),
	})

	toInsert, toRemove, skipped, err := readPDDiff(path, testLogger())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if skipped != 1 {
		t.Errorf("expected 1 skipped line, got %d", skipped)
	}
	if len(toInsert) != 1 || toInsert[0].ProbingDirectiveID != 1 {
		t.Errorf("expected the valid insert to survive, got %+v", toInsert)
	}
	if len(toRemove) != 1 || toRemove[0] != 2 {
		t.Errorf("expected the valid remove to survive, got %v", toRemove)
	}
}

func TestReadPDDiff_SkipsBlankLines(t *testing.T) {
	t.Parallel()
	path := writeDiffFile(t, [][]byte{
		[]byte(""),
		diffRemoveLine(1),
		[]byte(""),
	})
	toInsert, toRemove, skipped, err := readPDDiff(path, testLogger())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if skipped != 0 {
		t.Errorf("blank lines should not count as malformed, got %d skipped", skipped)
	}
	if len(toInsert) != 0 || len(toRemove) != 1 {
		t.Errorf("expected only the single remove op, got toInsert=%v toRemove=%v", toInsert, toRemove)
	}
}

func TestReadPDDiff_FileNotFound(t *testing.T) {
	t.Parallel()
	if _, _, _, err := readPDDiff("/nonexistent/diff.jsonl", testLogger()); err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
}

func TestReadPDDiff_ScannerError(t *testing.T) {
	t.Parallel()
	f, err := os.CreateTemp(t.TempDir(), "pds-diff-*.jsonl")
	if err != nil {
		t.Fatalf("cannot create temp file: %v", err)
	}
	// Same oversized-line technique as TestReadPDs_ScannerError: a line
	// longer than the scanner's configured 4MiB max triggers scanner.Err().
	if _, err := f.Write(make([]byte, 4*1024*1024+1)); err != nil {
		t.Fatalf("cannot write to temp file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close temp file: %v", err)
	}
	if _, _, _, err := readPDDiff(f.Name(), testLogger()); err == nil {
		t.Fatal("expected scanner error for oversized line, got nil")
	}
}

// -- ipKey --------------------------------------------------------------------

func TestIpKey_Nil(t *testing.T) {
	t.Parallel()
	if ipKey(nil) != "" {
		t.Error("expected empty string for nil IP")
	}
}

func TestIpKey_IPv4(t *testing.T) {
	t.Parallel()
	if ipKey(net.ParseIP("1.2.3.4")) == "" {
		t.Error("expected non-empty key for IPv4 address")
	}
}

func TestIpKey_IPv6(t *testing.T) {
	t.Parallel()
	if ipKey(net.ParseIP("2001:db8::1")) == "" {
		t.Error("expected non-empty key for IPv6 address")
	}
}

func TestIpKey_IPv4MappedIPv6AreEqual(t *testing.T) {
	t.Parallel()
	if ipKey(net.ParseIP("1.2.3.4")) != ipKey(net.ParseIP("::ffff:1.2.3.4")) {
		t.Error("IPv4 and its IPv4-mapped IPv6 form should produce the same key")
	}
}

// TestIpKey_MalformedLength covers the ipKey fix where a non-nil net.IP
// of an invalid length (neither 4 nor 16 bytes, so To16() returns nil)
// is treated as absent rather than stringifying To16()'s nil result.
// Nothing in the original test set exercised this case.
func TestIpKey_MalformedLength(t *testing.T) {
	t.Parallel()
	garbage := net.IP{1, 2, 3}
	if ipKey(garbage) != "" {
		t.Error("expected empty string for malformed-length IP")
	}
}

// -- recordImpact -------------------------------------------------------------

func TestRecordImpact_NilAddressAfterNonNil(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	addr := net.ParseIP("10.0.0.1")

	// Use a full FIE to avoid incrementing consecutiveMisses.
	if err := s.UpdateFromFIE(makeFIEFull(1, addr, net.ParseIP("10.0.0.2"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// NearInfo present but ReplyAddress nil: triggers recordImpact(nil, pd),
	// covering its nil address guard.
	fie := &model.ForwardingInfoElement{
		ProbingDirectiveID: 1,
		NearInfo:           &model.Info{ReplyAddress: nil},
		FarInfo:            &model.Info{ReplyAddress: net.ParseIP("10.0.0.2")},
	}
	if err := s.UpdateFromFIE(fie); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := s.impactRecords[ipKey(addr)]; ok {
		t.Error("expected impact record for old address to be removed")
	}
}

// -- UpdateFromFIE ------------------------------------------------------------

func TestUpdateFromFIE_UnknownID(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	// Unknown PD ID is treated as a stale FIE from a replaced directive — not an error.
	if err := s.UpdateFromFIE(makeFIETimeout(99)); err != nil {
		t.Fatalf("expected nil for unknown directive ID, got: %v", err)
	}
}

func TestUpdateFromFIE_NilNearAndFar(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	if err := s.UpdateFromFIE(makeFIETimeout(1)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s.pdMap[1].issuanceProb != 1.0 {
		t.Errorf("expected issuance prob 1.0, got %v", s.pdMap[1].issuanceProb)
	}
	if len(s.impactRecords) != 0 {
		t.Errorf("expected no impact records, got %d", len(s.impactRecords))
	}
}

func TestUpdateFromFIE_SingleDirectiveSingleAddress(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	// Use full FIE so the directive is considered yielding.
	if err := s.UpdateFromFIE(makeFIEFull(1, net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Only this directive impacts the address: probability stays 1.0.
	if s.pdMap[1].issuanceProb != 1.0 {
		t.Errorf("expected issuance prob 1.0, got %v", s.pdMap[1].issuanceProb)
	}
}

func TestUpdateFromFIE_AddressImpactsProb(t *testing.T) {
	t.Parallel()
	// Test near address sharing; far address follows the same logic symmetrically.
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1), makePD(2)})
	addr := net.ParseIP("10.0.0.1")

	if err := s.UpdateFromFIE(makeFIEFull(1, addr, net.ParseIP("10.0.1.1"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.UpdateFromFIE(makeFIEFull(2, addr, net.ParseIP("10.0.1.2"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Two directives share addr: maxImpacts=2, prob = min(1, impactThreshold * cycleDuration / 2).
	// cycleDuration uses the actual active-set size (len(s.pdMap)), not the
	// configured target (s.config.ActiveSetSize) — see UpdateFromFIE. Here
	// they differ: ActiveSetSize is len(pds)*2, but both PDs are the same
	// protocol, so the half-split logic gives all slots to that protocol and
	// both PDs load — len(s.pdMap) is 2, not the configured 4.
	cycleDuration := float64(len(s.pdMap)) / s.config.IssuanceRate
	wantProb := min(1.0, s.config.ImpactThreshold*cycleDuration/2.0)
	if s.pdMap[2].issuanceProb != wantProb {
		t.Errorf("expected issuance prob %.6f, got %v", wantProb, s.pdMap[2].issuanceProb)
	}
}

func TestUpdateFromFIE_AddressChange(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	addr1 := net.ParseIP("10.0.0.1")
	addr2 := net.ParseIP("10.0.0.2")
	far := net.ParseIP("10.0.0.3")

	if err := s.UpdateFromFIE(makeFIEFull(1, addr1, far)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.UpdateFromFIE(makeFIEFull(1, addr2, far)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := s.impactRecords[ipKey(addr1)]; ok {
		t.Error("expected impact record for addr1 to be removed")
	}
	if _, ok := s.impactRecords[ipKey(addr2)]; !ok {
		t.Error("expected impact record for addr2")
	}
}

func TestUpdateFromFIE_MaxOfNearAndFarImpacts(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1), makePD(2), makePD(3)})
	nearAddr := net.ParseIP("10.0.0.1")
	farAddr := net.ParseIP("10.0.0.2")

	if err := s.UpdateFromFIE(makeFIEFull(1, nearAddr, farAddr)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.UpdateFromFIE(makeFIEFull(2, net.ParseIP("10.0.0.3"), farAddr)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.UpdateFromFIE(makeFIEFull(3, net.ParseIP("10.0.0.4"), farAddr)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.UpdateFromFIE(makeFIEFull(1, nearAddr, farAddr)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// cycleDuration uses the actual active-set size (len(s.pdMap)), not the
	// configured target — same reasoning as TestUpdateFromFIE_AddressImpactsProb.
	cycleDuration := float64(len(s.pdMap)) / s.config.IssuanceRate
	want := min(1.0, s.config.ImpactThreshold*cycleDuration/3.0)
	if s.pdMap[1].issuanceProb != want {
		t.Errorf("expected issuance prob %.6f, got %.6f", want, s.pdMap[1].issuanceProb)
	}
}

func TestUpdateFromFIE_ConsecutiveMissesTriggersReplacement(t *testing.T) {
	t.Parallel()
	// Active set: pd1 (V4). Unused pool: pd2 (V4, same agent).
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 3)

	// Send ConsecutiveMissesThreshold nil FIEs to trigger replacement.
	for range s.config.ConsecutiveMissesThreshold {
		_ = s.UpdateFromFIE(makeFIETimeout(1))
	}

	// pd1 should be gone from active set, pd2 should be there.
	if _, ok := s.pdMap[1]; ok {
		t.Error("expected pd1 to be replaced out of active set")
	}
	if _, ok := s.pdMap[2]; !ok {
		t.Error("expected pd2 to be drawn into active set")
	}
}

// -- replacePD ----------------------------------------------------------------

func TestReplacePD_PermanentEviction(t *testing.T) {
	t.Parallel()
	// Active set: pd1 (V4). Unused pool: pd2, pd3 (V4, same agent).
	// MaxEvictions=1: a PD is permanently evicted after one recycling.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
			{ProbingDirectiveId: 3, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.3"},
		},
		1, 3, 1)

	triggerReplacement := func() {
		var activeID uint64
		for id := range s.pdMap {
			activeID = id
		}
		for range s.config.ConsecutiveMissesThreshold {
			_ = s.UpdateFromFIE(makeFIETimeout(activeID))
		}
	}

	// With MaxEvictions=1 and 3 PDs, each PD gets recycled once in the first
	// three rounds (evictionCount becomes 1). On the fourth round, the active
	// PD already has evictionCount=1 >= MaxEvictions and is permanently evicted.
	triggerReplacement()
	triggerReplacement()
	triggerReplacement()
	triggerReplacement()

	// Unused pool should have shrunk due to permanent eviction.
	if len(s.unusedByAgent["agent-a"][0]) >= 3 {
		t.Errorf("expected unused pool to shrink due to permanent eviction, got %d entries", len(s.unusedByAgent["agent-a"][0]))
	}
}

// -- eviction counting ---------------------------------------------------------

// A PD replaced by the Bernoulli experiment was throttled, not unproductive:
// it must go back to the pool without counting toward MaxEvictions, even when
// MaxEvictions is 0.
func TestReplacePD_BernoulliDoesNotCountTowardEviction(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 0)

	var activeID uint64
	for id := range s.pdMap {
		activeID = id
	}
	s.mutex.Lock()
	replacement := s.replacePD(s.pdMap[activeID], false)
	s.mutex.Unlock()

	if replacement == nil {
		t.Fatal("expected a replacement from the unused pool")
		return
	}
	if _, ok := s.known[activeID]; !ok {
		t.Error("expected the throttled PD to stay known: it was recycled, not evicted")
	}
	pool := s.unusedByAgent["agent-a"][0]
	if len(pool) != 1 || pool[0].probingDirectiveID != activeID {
		t.Fatalf("expected the throttled PD back in the pool, got %+v", pool)
	}
	if pool[0].evictionCount != 0 {
		t.Errorf("evictionCount = %d, want 0", pool[0].evictionCount)
	}
}

// A miss-driven replacement still counts: with the count at MaxEvictions the
// PD is permanently evicted.
func TestReplacePD_MissAtMaxEvictionsEvicts(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makePDV4(1), makePDV4(2)}, 1, 3, 2)

	var activeID uint64
	for id := range s.pdMap {
		activeID = id
	}
	s.pdMap[activeID].evictionCount = 2

	s.mutex.Lock()
	s.replacePD(s.pdMap[activeID], true)
	s.mutex.Unlock()

	if _, ok := s.known[activeID]; ok {
		t.Error("expected the PD to be permanently evicted")
	}
}

// A PD that yields again starts over: its eviction count goes back to 0.
func TestUpdateFromFIE_YieldResetsEvictionCount(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makePDV4(1)}, 1, 3, 3)
	s.pdMap[1].evictionCount = 2
	s.pdMap[1].consecutiveMisses = 1

	if err := s.UpdateFromFIE(makeFIEFull(1, net.ParseIP("198.51.100.1"), net.ParseIP("198.51.100.2"))); err != nil {
		t.Fatalf("UpdateFromFIE: %v", err)
	}
	if got := s.pdMap[1].evictionCount; got != 0 {
		t.Errorf("evictionCount = %d, want 0 after a yield", got)
	}
	if got := s.pdMap[1].consecutiveMisses; got != 0 {
		t.Errorf("consecutiveMisses = %d, want 0 after a yield", got)
	}
}

// A miss does not reset the count.
func TestUpdateFromFIE_MissKeepsEvictionCount(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makePDV4(1)}, 1, 3, 3)
	s.pdMap[1].evictionCount = 2

	if err := s.UpdateFromFIE(makeFIETimeout(1)); err != nil {
		t.Fatalf("UpdateFromFIE: %v", err)
	}
	if got := s.pdMap[1].evictionCount; got != 2 {
		t.Errorf("evictionCount = %d, want 2 after a single miss", got)
	}
}

func TestReplacePD_PoolExhausted(t *testing.T) {
	t.Parallel()
	// Active set: pd1 only, no unused pool.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
		},
		1, 3, 3)

	// Trigger replacement — unused pool is empty, replacePD returns nil.
	for range s.config.ConsecutiveMissesThreshold {
		_ = s.UpdateFromFIE(makeFIETimeout(1))
	}
	// pd1 moved to unused pool, active set is empty — NextPD returns nil.
	s.issuancePeriod = 0
	pd := s.NextPD(context.Background())
	if pd != nil {
		t.Errorf("expected nil from NextPD when pool exhausted, got pd %d", pd.ProbingDirectiveID)
	}
}

// TestReplacePD_PoolExhaustedRemovesDeadSlot checks the randomizer stops
// yielding a PD removed from pdMap, which would waste an issuance slot per draw.
func TestReplacePD_PoolExhaustedRemovesDeadSlot(t *testing.T) {
	t.Parallel()
	// Active: pd1, pd2 (agent-a). No unused pool, so replacing either
	// one exhausts it.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		2, 3, 3)

	for range s.config.ConsecutiveMissesThreshold {
		_ = s.UpdateFromFIE(makeFIETimeout(1))
	}
	if _, ok := s.pdMap[1]; ok {
		t.Fatal("expected pd1 to be out of the active set")
	}
	if got := s.randomizer.Len(); got != 1 {
		t.Fatalf("expected the randomizer to hold only pd2, got Len() = %d", got)
	}

	s.issuancePeriod = 0
	for i := range 20 {
		pd := s.NextPD(context.Background())
		if pd == nil || pd.ProbingDirectiveID != 2 {
			t.Fatalf("draw %d: expected pd2, got %v", i, pd)
		}
	}
}

// -- ApplyDiff --------------------------------------------------------------

func TestApplyDiff_InsertAddsToUnusedPool(t *testing.T) {
	t.Parallel()
	// ActiveSetSize matches the single starter PD exactly: no deficit, so
	// topUpActiveSet stays a no-op and doesn't promote the new insert.
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makePDV4(1)}, 1, 3, 3)
	newPD := makeModelPD(t, 2, "agent-b", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.9")

	s.ApplyDiff([]*model.ProbingDirective{newPD}, nil)

	found := false
	for _, u := range s.unusedByAgent["agent-b"][0] {
		if u.probingDirectiveID == 2 {
			found = true
		}
	}
	if !found {
		t.Error("expected new PD to be inserted into agent-b's unused pool")
	}
}

func TestApplyDiff_RemovesFromUnusedPoolImmediately(t *testing.T) {
	t.Parallel()
	// Active set: pd1. Unused pool: pd2, both agent-a.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 3)
	if len(s.unusedByAgent["agent-a"][0]) != 1 {
		t.Fatalf("expected pd2 in unused pool before diff, got %d entries", len(s.unusedByAgent["agent-a"][0]))
	}

	s.ApplyDiff(nil, []uint64{2})

	if len(s.unusedByAgent["agent-a"][0]) != 0 {
		t.Errorf("expected pd2 removed from unused pool, got %d entries", len(s.unusedByAgent["agent-a"][0]))
	}
}

// TestApplyDiff_TombstonedActivePDIsPermanentlyEvicted is the core removal
// test: ApplyDiff tombstones an active PD, and recycleOrEvict then evicts it
// instead of recycling. MaxEvictions is generous so the cap can't explain it.
func TestApplyDiff_TombstonedActivePDIsPermanentlyEvicted(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 3)

	s.ApplyDiff(nil, []uint64{1})

	pd1, ok := s.pdMap[1]
	if !ok {
		t.Fatal("expected pd1 to still be active immediately after ApplyDiff — can't yank mid-flight")
	}
	if !pd1.markedForRemoval {
		t.Error("expected pd1 to be marked for removal")
	}
	if pd1.issuanceProb != 0 {
		t.Errorf("expected issuanceProb forced to 0, got %v", pd1.issuanceProb)
	}

	// Simulate pd1's next natural replacement cycle.
	s.mutex.Lock()
	s.replacePD(pd1, true)
	s.mutex.Unlock()

	if _, ok := s.pdMap[1]; ok {
		t.Error("expected pd1 to be gone from the active set after replacement")
	}
	for _, u := range s.unusedByAgent["agent-a"][0] {
		if u.probingDirectiveID == 1 {
			t.Error("expected pd1 to be permanently evicted, not recycled back into the unused pool")
		}
	}
}

func TestApplyDiff_SkipsDuplicateOfActivePD(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	original := s.pdMap[1].directive

	dup := makeModelPD(t, 1, "agent-other", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.55")
	s.ApplyDiff([]*model.ProbingDirective{dup}, nil)

	if s.pdMap[1].directive != original {
		t.Error("expected active pd1 to be untouched by a duplicate insert")
	}
	if len(s.unusedByAgent["agent-other"][0]) != 0 {
		t.Error("expected duplicate insert to be skipped, not added to unused pool")
	}
}

func TestApplyDiff_SkipsDuplicateOfUnusedPD(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 3)

	dup := makeModelPD(t, 2, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.2")
	s.ApplyDiff([]*model.ProbingDirective{dup}, nil)

	if len(s.unusedByAgent["agent-a"][0]) != 1 {
		t.Errorf("expected unused pool to still have exactly 1 entry, got %d", len(s.unusedByAgent["agent-a"][0]))
	}
}

func TestApplyDiff_SkipsIntraBatchDuplicate(t *testing.T) {
	t.Parallel()
	// Same no-deficit reasoning as TestApplyDiff_InsertAddsToUnusedPool.
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makePDV4(1)}, 1, 3, 3)

	pdA := makeModelPD(t, 2, "agent-x", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.5")
	pdB := makeModelPD(t, 2, "agent-x", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.6")
	s.ApplyDiff([]*model.ProbingDirective{pdA, pdB}, nil)

	if len(s.unusedByAgent["agent-x"][0]) != 1 {
		t.Errorf("expected exactly 1 entry from a same-batch duplicate insert, got %d", len(s.unusedByAgent["agent-x"][0]))
	}
}

func TestApplyDiff_SkipsEmptyAgentID(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})

	invalid := makeModelPD(t, 2, "", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.7")
	s.ApplyDiff([]*model.ProbingDirective{invalid}, nil)

	if pools, ok := s.unusedByAgent[""]; ok && (len(pools[0]) != 0 || len(pools[1]) != 0) {
		t.Error("expected PD with empty AgentID to be skipped, not inserted")
	}
}

func TestApplyDiff_NoOpWhenBothEmpty(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	before := len(s.pdMap)

	s.ApplyDiff(nil, nil)

	if len(s.pdMap) != before {
		t.Errorf("expected ApplyDiff with no inserts/removes to be a no-op, active set size changed from %d to %d", before, len(s.pdMap))
	}
}

// TestUpdateFromFIE_DoesNotResurrectTombstonedPD checks an FIE for a
// tombstoned PD doesn't raise issuanceProb above 0 (the path the replacePD-
// based tombstone test never exercises).
func TestUpdateFromFIE_DoesNotResurrectTombstonedPD(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})

	s.ApplyDiff(nil, []uint64{1})
	if err := s.UpdateFromFIE(makeFIEFull(1, net.ParseIP("10.0.0.1"), net.ParseIP("10.0.0.2"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	pd, ok := s.pdMap[1]
	if !ok {
		t.Fatal("expected pd1 to still be active")
	}
	if !pd.markedForRemoval {
		t.Error("expected pd1 to remain marked for removal")
	}
	if pd.issuanceProb != 0 {
		t.Errorf("expected issuanceProb to stay 0 after an FIE, got %v", pd.issuanceProb)
	}
}

// TestApplyDiff_PDsTotalTracksDiff checks PDsTotal follows the diff: inserts
// add, unused removals subtract at once, a tombstoned PD only once evicted.
func TestApplyDiff_PDsTotalTracksDiff(t *testing.T) {
	t.Parallel()
	// Active: pd1. Unused: pd2. Both agent-a. PDsTotal starts at 2.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 3)
	if got := testutil.ToFloat64(s.metrics.PDsTotal); got != 2 {
		t.Fatalf("expected PDsTotal 2 at startup, got %v", got)
	}

	// +2 inserts, -1 unused removal (pd2).
	s.ApplyDiff([]*model.ProbingDirective{
		makeModelPD(t, 3, "agent-b", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.3"),
		makeModelPD(t, 4, "agent-b", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.4"),
	}, []uint64{2})
	if got := testutil.ToFloat64(s.metrics.PDsTotal); got != 3 {
		t.Errorf("expected PDsTotal 3 after +2/-1, got %v", got)
	}

	// Tombstoning active pd1 doesn't change the total yet...
	s.ApplyDiff(nil, []uint64{1})
	if got := testutil.ToFloat64(s.metrics.PDsTotal); got != 3 {
		t.Errorf("expected PDsTotal unchanged (3) while pd1 is only tombstoned, got %v", got)
	}

	// ...only its eviction does.
	s.mutex.Lock()
	s.replacePD(s.pdMap[1], true)
	s.mutex.Unlock()
	if got := testutil.ToFloat64(s.metrics.PDsTotal); got != 2 {
		t.Errorf("expected PDsTotal 2 after pd1's eviction, got %v", got)
	}
}

// -- topUpActiveSet (via ApplyDiff) ------------------------------------------

// TestApplyDiff_PromotesFromUnusedPoolAfterExhaustion reproduces the real
// bug: unused-pool exhaustion permanently shrinks the active set (replacePD
// removes the dead slot from both pdMap and the randomizer), and a diff that
// only adds unused supply used to never refill it. topUpActiveSet (called at
// the end of ApplyDiff) closes that gap.
func TestApplyDiff_PromotesFromUnusedPoolAfterExhaustion(t *testing.T) {
	t.Parallel()
	// Active: pd1, pd2 (agent-a). No unused pool, so replacing either exhausts it.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		2, 3, 3)

	for range s.config.ConsecutiveMissesThreshold {
		_ = s.UpdateFromFIE(makeFIETimeout(1))
	}
	if len(s.pdMap) != 1 {
		t.Fatalf("expected the active set to have shrunk to 1 after exhaustion, got %d", len(s.pdMap))
	}
	if got := s.randomizer.Len(); got != 1 {
		t.Fatalf("expected the randomizer to have shrunk to 1 too, got %d", got)
	}

	// A diff supplying a new agent-a PD should refill the lost slot.
	s.ApplyDiff([]*model.ProbingDirective{
		makeModelPD(t, 10, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.10"),
	}, nil)

	if len(s.pdMap) != 2 {
		t.Errorf("expected the active set back to 2 after top-up, got %d", len(s.pdMap))
	}
	if got := s.randomizer.Len(); got != 2 {
		t.Errorf("expected the randomizer back to 2 after top-up, got %d", got)
	}
	// The pool holds both the recycled pd1 and the inserted pd10, and the
	// promotion is a draw between them, so either may be the one promoted.
	var promoted uint64
	for id := range s.pdMap {
		if id != 2 {
			promoted = id
		}
	}
	if promoted != 1 && promoted != 10 {
		t.Fatalf("expected pd1 or pd10 to be promoted, got pd %d", promoted)
	}

	// And it should actually be drawable, not just present in pdMap.
	s.issuancePeriod = 0
	seen := map[uint64]bool{}
	for i := 0; i < 20; i++ {
		if pd := s.NextPD(context.Background()); pd != nil {
			seen[pd.ProbingDirectiveID] = true
		}
	}
	if !seen[promoted] {
		t.Error("expected the promoted PD to be drawable via NextPD")
	}
}

// TestApplyDiff_TopUpStopsAtActiveSetSize checks promotion doesn't overshoot
// the configured target even when the unused pool has more supply than the
// deficit.
func TestApplyDiff_TopUpStopsAtActiveSetSize(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
		},
		1, 3, 3) // ActiveSetSize 1, already at target

	s.ApplyDiff([]*model.ProbingDirective{
		makeModelPD(t, 2, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.2"),
		makeModelPD(t, 3, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.3"),
	}, nil)

	if len(s.pdMap) != 1 {
		t.Errorf("expected active set to stay at ActiveSetSize (1), got %d", len(s.pdMap))
	}
	if total := len(s.unusedByAgent["agent-a"][0]); total != 2 {
		t.Errorf("expected both inserts to land in the unused pool untouched, got %d", total)
	}
}

// countByVersion tallies s.pdMap's directives by IP version.
func countByVersion(s *Scheduler) (v4, v6 int) {
	for _, pd := range s.pdMap {
		if pd.directive.IPVersion == wire.IPVersion_IP_VERSION_IPV6 {
			v6++
		} else {
			v4++
		}
	}
	return v4, v6
}

// TestApplyDiff_TopUpRespectsV4V6HalfSplit checks top-up targets the same
// v4/v6 half-split as the startup load, not just an agent-fair total count.
func TestApplyDiff_TopUpRespectsV4V6HalfSplit(t *testing.T) {
	t.Parallel()
	// One starter v4 PD, no v6 at construction (so NewScheduler gives v4 the
	// full ActiveSetSize at startup, same as TestNewScheduler_OnlyV4) —
	// deliberately the opposite of the target this test checks, so passing
	// here can't be a startup coincidence.
	s, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1000.0,
		PDPathV4:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"}}),
		ImpactThreshold:            1.0,
		ActiveSetSize:              10,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v4, v6 := countByVersion(s); v4 != 1 || v6 != 0 {
		t.Fatalf("expected 1 v4 / 0 v6 at startup, got %d/%d", v4, v6)
	}

	var toInsert []*model.ProbingDirective
	for i := uint64(100); i < 110; i++ { // 10 new v4 PDs, ample supply
		toInsert = append(toInsert, makeModelPD(t, i, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"))
	}
	for i := uint64(200); i < 209; i++ { // 9 new v6 PDs, ample supply
		toInsert = append(toInsert, makeModelPD(t, i, "agent-a", wire.IPVersion_IP_VERSION_IPV6, "2001:db8::1"))
	}
	s.ApplyDiff(toInsert, nil)

	if len(s.pdMap) != 10 {
		t.Fatalf("expected the active set to reach ActiveSetSize (10), got %d", len(s.pdMap))
	}
	v4, v6 := countByVersion(s)
	if v4 != 5 || v6 != 5 {
		t.Errorf("expected a 5/5 v4/v6 split, got %d/%d", v4, v6)
	}
}

// TestApplyDiff_TopUpDoesNotSpilloverBetweenProtocols checks that when one
// protocol's unused supply can't fill its half, those slots stay empty
// rather than being backfilled by the other protocol's surplus.
func TestApplyDiff_TopUpDoesNotSpilloverBetweenProtocols(t *testing.T) {
	t.Parallel()
	s, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1000.0,
		PDPathV4:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"}}),
		ImpactThreshold:            1.0,
		ActiveSetSize:              10,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var toInsert []*model.ProbingDirective
	for i := uint64(100); i < 120; i++ { // 20 new v4 PDs — plenty of surplus
		toInsert = append(toInsert, makeModelPD(t, i, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"))
	}
	// Only 1 new v6 PD — scarce, can't fill its half of the target (5).
	toInsert = append(toInsert, makeModelPD(t, 200, "agent-a", wire.IPVersion_IP_VERSION_IPV6, "2001:db8::1"))
	s.ApplyDiff(toInsert, nil)

	// deficit=9, v4Need=min(9,5-1)=4, v6Need=min(5,5-0)=5 but only 1
	// available: promoted = 4+1 = 5, final active = 1+5 = 6, well short of
	// ActiveSetSize=10 despite 16 spare v4 PDs sitting unused.
	if len(s.pdMap) != 6 {
		t.Fatalf("expected active set at 6 (not spilling v4 surplus into v6's shortfall), got %d", len(s.pdMap))
	}
	v4, v6 := countByVersion(s)
	if v4 != 5 || v6 != 1 {
		t.Errorf("expected 5 v4 / 1 v6 (v6 capped by its own scarce supply), got %d/%d", v4, v6)
	}
	if remaining := len(s.unusedByAgent["agent-a"][0]); remaining != 16 {
		t.Errorf("expected 16 v4 PDs left unpromoted in the unused pool, got %d", remaining)
	}
}

// TestApplyDiff_TopUpCountsExistingActiveV6 covers topUpActiveSet's active-
// count loop actually incrementing v6ActiveNow: every other top-up test's
// v6 PDs only ever arrive as new unused supply within the same ApplyDiff
// call, so that branch of the counting loop is otherwise never taken.
func TestApplyDiff_TopUpCountsExistingActiveV6(t *testing.T) {
	t.Parallel()
	s, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1000.0,
		PDPathV4:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"}}),
		PDPathV6:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV6, DestinationAddress: "2001:db8::1"}}),
		ImpactThreshold:            1.0,
		ActiveSetSize:              10,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if v4, v6 := countByVersion(s); v4 != 1 || v6 != 1 {
		t.Fatalf("expected 1 active v4 and 1 active v6 at startup, got %d/%d", v4, v6)
	}

	var toInsert []*model.ProbingDirective
	for i := uint64(100); i < 110; i++ {
		toInsert = append(toInsert, makeModelPD(t, i, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"))
	}
	for i := uint64(200); i < 210; i++ {
		toInsert = append(toInsert, makeModelPD(t, i, "agent-a", wire.IPVersion_IP_VERSION_IPV6, "2001:db8::1"))
	}
	s.ApplyDiff(toInsert, nil)

	if len(s.pdMap) != 10 {
		t.Fatalf("expected the active set to reach ActiveSetSize (10), got %d", len(s.pdMap))
	}
	v4, v6 := countByVersion(s)
	if v4 != 5 || v6 != 5 {
		t.Errorf("expected a 5/5 split counting the pre-existing actives, got %d/%d", v4, v6)
	}
}

// TestApplyDiff_TopUpGivesFullCapacityToV6WhenV4Absent covers
// topUpActiveSet's other switch case: when v4 has zero PDs anywhere
// (active or unused), v6 gets the full ActiveSetSize target rather than
// just half. The symmetric case (v6 absent) is already exercised by every
// V4-only top-up test; this is the direction none of them cover.
func TestApplyDiff_TopUpGivesFullCapacityToV6WhenV4Absent(t *testing.T) {
	t.Parallel()
	s, err := NewScheduler(&SchedulerConfig{
		Seed:                       0,
		IssuanceRate:               1000.0,
		PDPathV6:                   writeSchedulerPDFile(t, []*wire.ProbingDirective{{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV6, DestinationAddress: "2001:db8::1"}}),
		ImpactThreshold:            1.0,
		ActiveSetSize:              10,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var toInsert []*model.ProbingDirective
	for i := uint64(200); i < 209; i++ { // 9 new v6 PDs, no v4 anywhere in the system
		toInsert = append(toInsert, makeModelPD(t, i, "agent-a", wire.IPVersion_IP_VERSION_IPV6, "2001:db8::1"))
	}
	s.ApplyDiff(toInsert, nil)

	if len(s.pdMap) != 10 {
		t.Fatalf("expected v6 to fill the entire ActiveSetSize (10) since v4 has no supply at all, got %d", len(s.pdMap))
	}
	v4, v6 := countByVersion(s)
	if v4 != 0 || v6 != 10 {
		t.Errorf("expected 0 v4 / 10 v6, got %d/%d", v4, v6)
	}
}

// TestApplyDiff_TopUpFavorsAgentWithFewestActive checks that a refill goes to
// the agent with the fewest active PDs, not to the first agent in ID order.
func TestApplyDiff_TopUpFavorsAgentWithFewestActive(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
		},
		2, 3, 3) // ActiveSetSize 2, deficit 1

	s.ApplyDiff([]*model.ProbingDirective{
		makeModelPD(t, 2, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.2"),
		makeModelPD(t, 3, "agent-b", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.3"),
	}, nil)

	if len(s.pdMap) != 2 {
		t.Fatalf("expected active set at ActiveSetSize (2), got %d", len(s.pdMap))
	}
	if _, ok := s.pdMap[3]; !ok {
		t.Error("expected agent-b's PD to be promoted: it had no active PD")
	}
	if len(s.unusedByAgent["agent-a"][0]) != 1 {
		t.Error("expected agent-a's PD to be left untouched in the unused pool")
	}
}

// TestApplyDiff_TopUpRebalancesAgentsAfterExhaustion covers the case where an
// agent lost active slots: the refill must bring it back level with the others
// instead of spreading the deficit evenly.
func TestApplyDiff_TopUpRebalancesAgentsAfterExhaustion(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
		},
		4, 3, 3) // ActiveSetSize 4, deficit 3

	var diff []*model.ProbingDirective
	for id := uint64(2); id <= 4; id++ {
		diff = append(diff, makeModelPD(t, id, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.2"))
	}
	for id := uint64(5); id <= 7; id++ {
		diff = append(diff, makeModelPD(t, id, "agent-b", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.3"))
	}
	s.ApplyDiff(diff, nil)

	activeByAgent := make(map[string]int)
	for _, ps := range s.pdMap {
		activeByAgent[ps.directive.AgentID]++
	}
	if activeByAgent["agent-a"] != 2 || activeByAgent["agent-b"] != 2 {
		t.Errorf("active per agent = %v, want agent-a 2 and agent-b 2", activeByAgent)
	}
}

// -- watchPDDiffReload ----------------------------------------------------------

func TestWatchPDDiffReload_NoDiffPathBlocksUntilCtxDone(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- watchPDDiffReload(ctx, nil, "", testLogger())
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("expected nil error, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("watchPDDiffReload did not return after ctx cancellation")
	}
}

func TestWatchPDDiffReload_CtxDoneBeforeSignal(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	path := writeDiffFile(t, [][]byte{diffRemoveLine(99)}) // ID not present; harmless if ever read

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- watchPDDiffReload(ctx, s, path, testLogger())
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("expected nil error, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("watchPDDiffReload did not return after ctx cancellation")
	}
}

// pdIsKnown reports whether id is present anywhere in s — active or still
// unused under agentID — since a diff's insert can land in either place: it
// stays unused, or topUpActiveSet promotes it immediately if the active set
// was under ActiveSetSize.
func pdIsKnown(s *Scheduler, agentID string, id uint64) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if _, ok := s.pdMap[id]; ok {
		return true
	}
	for _, v := range s.unusedByAgent[agentID] {
		for _, u := range v {
			if u.probingDirectiveID == id {
				return true
			}
		}
	}
	return false
}

// armSIGHUPHandling makes the runtime catch SIGHUP before a test sends one,
// so a signal racing a goroutine's signal.Notify can't hit the default
// (terminating) action.
func armSIGHUPHandling(t *testing.T) {
	t.Helper()
	dummy := make(chan os.Signal, 1)
	signal.Notify(dummy, syscall.SIGHUP)
	t.Cleanup(func() { signal.Stop(dummy) })
}

// TestWatchPDDiffReload_AppliesDiffOnSignal sends a real SIGHUP. Not
// parallel: signals are process-wide.
func TestWatchPDDiffReload_AppliesDiffOnSignal(t *testing.T) {
	armSIGHUPHandling(t)

	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	path := writeDiffFile(t, [][]byte{
		diffInsertLine(t, &wire.ProbingDirective{ProbingDirectiveId: 2, AgentId: "agent-z", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.20"}),
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- watchPDDiffReload(ctx, s, path, testLogger())
	}()

	// Loose timing is safe: armSIGHUPHandling already stops the signal terminating the process.
	time.Sleep(20 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("cannot send SIGHUP: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pdIsKnown(s, "agent-z", 2) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected PD diff to be applied after SIGHUP")
}

// TestWatchPDDiffReload_LogsAndContinuesOnReadError checks an unreadable diff
// file is logged rather than stopping the watcher.
func TestWatchPDDiffReload_LogsAndContinuesOnReadError(t *testing.T) {
	armSIGHUPHandling(t)

	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	badPath := "/nonexistent/diff.jsonl"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- watchPDDiffReload(ctx, s, badPath, testLogger())
	}()

	time.Sleep(20 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("cannot send SIGHUP: %v", err)
	}
	// Give the (expected-to-fail) read a moment to complete.
	time.Sleep(50 * time.Millisecond)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("expected watchPDDiffReload to still exit cleanly on ctx cancellation after a read error, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("watchPDDiffReload did not return after ctx cancellation — loop may have exited on the earlier read error instead of continuing")
	}
}

func TestWatchPDDiffReload_WarnsOnMalformedLines(t *testing.T) {
	armSIGHUPHandling(t)

	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	path := writeDiffFile(t, [][]byte{
		diffInsertLine(t, &wire.ProbingDirective{ProbingDirectiveId: 2, AgentId: "agent-z", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.20"}),
		[]byte(`not valid json`),
	})
	buf := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(buf, nil))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = watchPDDiffReload(ctx, s, path, logger) }()

	time.Sleep(20 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("cannot send SIGHUP: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pdIsKnown(s, "agent-z", 2) {
			if !strings.Contains(buf.String(), "skipped_malformed=1") {
				t.Errorf("expected a skipped_malformed=1 warning, got logs: %q", buf.String())
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected the valid insert to be applied despite the malformed line")
}

// TestWatchPDDiffReload_NoDiffPathIgnoresSIGHUP guards against SIGHUP
// terminating the process when hot-reload is disabled. armSIGHUPHandling
// would mask that, so this asserts on the watcher's own "ignoring" log.
func TestWatchPDDiffReload_NoDiffPathIgnoresSIGHUP(t *testing.T) {
	armSIGHUPHandling(t)

	buf := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(buf, nil))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- watchPDDiffReload(ctx, nil, "", logger)
	}()

	time.Sleep(20 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("cannot send SIGHUP: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(buf.String(), "ignoring") {
		if time.Now().After(deadline) {
			t.Fatalf("expected the watcher to log that it ignored SIGHUP, got logs: %q", buf.String())
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case err := <-done:
		t.Fatalf("watcher exited on SIGHUP (err=%v); it should keep running", err)
	default:
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("expected nil on ctx cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("watcher did not return after ctx cancellation")
	}
}

// -- NextPD -------------------------------------------------------------------

func TestNextPD_PoolExhaustedOnBernoulli(t *testing.T) {
	t.Parallel()
	// Single PD, no unused pool — Bernoulli failure with nothing to replace from.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
		},
		1, 100, 3)

	// Force Bernoulli failure — unused pool is empty so replacePD returns nil.
	s.pdMap[1].issuanceProb = 0.0
	s.issuancePeriod = 0
	pd := s.NextPD(context.Background())
	if pd != nil {
		t.Errorf("expected nil when pool exhausted on Bernoulli failure, got pd %d", pd.ProbingDirectiveID)
	}
}

func TestNextPD_ReturnsDirective(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	if pd := s.NextPD(context.Background()); pd == nil {
		t.Fatal("expected non-nil directive (issuance prob is 1.0)")
	}
}

func TestNextPD_ReplacesOnLowProbability(t *testing.T) {
	t.Parallel()
	// Active set: pd1 (V4). Unused pool: pd2 (V4, same agent).
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 3)

	// Force issuance prob to 0 to guarantee Bernoulli failure and replacement.
	s.pdMap[1].issuanceProb = 0.0
	pd := s.NextPD(context.Background())
	// Should return the replacement (pd2), not nil.
	if pd == nil || pd.ProbingDirectiveID != 2 {
		t.Errorf("expected replacement pd2, got %v", pd)
	}
}

func TestNextPD_CycleDurationObserved(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	s.issuancePeriod = 0
	for range 3 {
		s.NextPD(context.Background())
	}
}

func TestUpdateFromFIE_TimeoutClearsStaleAddress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		firstFIE func(net.IP) *model.ForwardingInfoElement
		resetFIE func(net.IP) *model.ForwardingInfoElement
	}{
		{
			name: "near address",
			firstFIE: func(addr net.IP) *model.ForwardingInfoElement {
				return makeFIEFull(1, addr, net.ParseIP("10.0.0.99"))
			},
			resetFIE: func(addr net.IP) *model.ForwardingInfoElement {
				return makeFIEFull(1, nil, net.ParseIP("10.0.0.99"))
			},
		},
		{
			name: "far address",
			firstFIE: func(addr net.IP) *model.ForwardingInfoElement {
				return makeFIEFull(1, net.ParseIP("10.0.0.99"), addr)
			},
			resetFIE: func(addr net.IP) *model.ForwardingInfoElement {
				return makeFIEFull(1, net.ParseIP("10.0.0.99"), nil)
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
			addr := net.ParseIP("10.0.0.1")

			if err := s.UpdateFromFIE(tt.firstFIE(addr)); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if _, ok := s.impactRecords[ipKey(addr)]; !ok {
				t.Fatalf("expected impact record for %s", tt.name)
			}

			if err := s.UpdateFromFIE(tt.resetFIE(addr)); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if _, ok := s.impactRecords[ipKey(addr)]; ok {
				t.Errorf("expected stale %s impact record to be removed", tt.name)
			}
			if pd, ok := s.pdMap[1]; ok {
				if pd.issuanceProb != 1.0 {
					t.Errorf("expected issuance prob 1.0 after address cleared, got %v", pd.issuanceProb)
				}
			}
		})
	}
}

// -- Additional coverage -------------------------------------------------------

func TestNewScheduler_NilConfig(t *testing.T) {
	t.Parallel()
	if _, err := NewScheduler(nil, testLogger(), testMetrics()); err == nil {
		t.Fatal("expected error for nil config, got nil")
	}
}

// TestReadPDs_InvalidDirective covers a line that's syntactically valid
// protojson but semantically rejected by model.ProbingDirectiveFromProto
// (missing destination_address) — distinct from TestReadPDs_InvalidJSON,
// which fails earlier, at the protojson syntax level.
func TestReadPDs_InvalidDirective(t *testing.T) {
	t.Parallel()
	f, err := os.CreateTemp(t.TempDir(), "pds-*.jsonl")
	if err != nil {
		t.Fatalf("cannot create temp file: %v", err)
	}
	pd := &wire.ProbingDirective{ProbingDirectiveId: 1} // no destination_address
	b, err := protojson.Marshal(pd)
	if err != nil {
		t.Fatalf("cannot marshal PD: %v", err)
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		t.Fatalf("cannot write to temp file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close temp file: %v", err)
	}
	_, err = NewScheduler(&SchedulerConfig{
		Seed: 0, IssuanceRate: 1.0, PDPathV4: f.Name(),
		ImpactThreshold: 1.0, ActiveSetSize: 1, ConsecutiveMissesThreshold: 3, MaxEvictions: 3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected error for PD missing destination_address, got nil")
	}
}

// TestNextPD_TimerBasedWait exercises waitUntil's timer path: lastIssuance
// is set to now so nextTime is genuinely in the future, unlike the
// zero-value default, which puts it in the past and skips the timer.
func TestNextPD_TimerBasedWait(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makePD(1)},
		1, 3, 3)
	s.issuancePeriod = 20 * time.Millisecond
	s.lastIssuance = time.Now()

	if pd := s.NextPD(context.Background()); pd == nil {
		t.Fatal("expected non-nil directive")
	}
}

// TestNextPD_ContextCanceledDuringTimerWait exercises the ctx.Done() case
// of the same branch. lastIssuance is set to now (not left at its
// zero-value default) so nextTime is genuinely in the future — otherwise
// the timer would fire immediately regardless of issuancePeriod, racing
// with ctx.Done() instead of deterministically testing cancellation.
func TestNextPD_ContextCanceledDuringTimerWait(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makePD(1)},
		1, 3, 3)
	s.issuancePeriod = time.Second
	s.lastIssuance = time.Now()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if pd := s.NextPD(ctx); pd != nil {
		t.Errorf("expected nil after context cancellation, got pd %d", pd.ProbingDirectiveID)
	}
}

// TestWaitUntil_CanceledWithPastDeadline covers the no-wait path: a
// deadline already passed must still honor a canceled ctx.
func TestWaitUntil_CanceledWithPastDeadline(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if s.waitUntil(ctx, time.Now().Add(-time.Second)) {
		t.Error("expected false for a canceled ctx even with a past deadline")
	}
}

// TestNextPD_FixedGridCatchUp checks that while behind schedule (within
// maxIssuanceLag), each call advances lastIssuance by exactly one period
// instead of resetting it to now, so missed slots are issued rather than lost.
func TestNextPD_FixedGridCatchUp(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	s.issuancePeriod = time.Millisecond
	base := time.Now().Add(-maxIssuanceLag / 2)
	s.lastIssuance = base

	const calls = 5
	for range calls {
		if pd := s.NextPD(context.Background()); pd == nil {
			t.Fatal("expected non-nil directive")
		}
	}

	if want := base.Add(calls * s.issuancePeriod); !s.lastIssuance.Equal(want) {
		t.Errorf("expected lastIssuance on the grid at %v, got %v (off by %v)",
			want, s.lastIssuance, s.lastIssuance.Sub(want))
	}
}

// TestNextPD_LagBeyondCapResets checks that falling more than
// maxIssuanceLag behind drops the backlog instead of bursting it.
func TestNextPD_LagBeyondCapResets(t *testing.T) {
	t.Parallel()
	s := newTestScheduler(t, []*wire.ProbingDirective{makePD(1)})
	s.issuancePeriod = time.Millisecond
	s.lastIssuance = time.Now().Add(-10 * maxIssuanceLag)

	before := time.Now()
	if pd := s.NextPD(context.Background()); pd == nil {
		t.Fatal("expected non-nil directive")
	}

	if s.lastIssuance.Before(before) {
		t.Errorf("expected lastIssuance reset to now (>= %v), got %v", before, s.lastIssuance)
	}
}

// TestNextPD_StalePDDuringWait exercises the actual race-condition guard
// the earlier concurrency fix added: pd is selected, then replaced by a
// concurrent call (simulating UpdateFromFIE's consecutive-miss
// replacement) while NextPD is still waiting — NextPD must detect this
// and return nil rather than acting on a stale pdState. This needs real
// goroutine timing, unlike everything else in this file.
func TestNextPD_StalePDDuringWait(t *testing.T) {
	t.Parallel()
	// Active set: pd1. Unused pool: pd2 (same agent/protocol) for replacePD
	// to draw from.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{
			{ProbingDirectiveId: 1, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"},
			{ProbingDirectiveId: 2, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.2"},
		},
		1, 3, 3)

	// Force Bernoulli failure once the wait completes, so NextPD takes the
	// replace path and reaches the stale-pd check.
	s.pdMap[1].issuanceProb = 0.0
	s.issuancePeriod = 100 * time.Millisecond
	s.lastIssuance = time.Now()

	resultCh := make(chan *model.ProbingDirective, 1)
	go func() {
		resultCh <- s.NextPD(context.Background())
	}()

	// Let NextPD pass selection and enter its wait, then replace pd1 out
	// from under it — the same effect a concurrent UpdateFromFIE call
	// would have.
	time.Sleep(20 * time.Millisecond)
	s.mutex.Lock()
	s.replacePD(s.pdMap[1], true)
	s.mutex.Unlock()

	if pd := <-resultCh; pd != nil {
		t.Errorf("expected nil (pd already replaced concurrently), got pd %d", pd.ProbingDirectiveID)
	}
}

// newLoadedPDs builds the loadedPDs that loadPDFile would produce for pds.
func newLoadedPDs(t *testing.T, pds []*model.ProbingDirective) *loadedPDs {
	t.Helper()
	loaded := &loadedPDs{byAgent: make(map[string][]unusedPD)}
	for _, pd := range pds {
		u, err := newUnusedPD(pd, 0)
		if err != nil {
			t.Fatalf("cannot pack test directive %d: %v", pd.ProbingDirectiveID, err)
		}
		if _, ok := loaded.byAgent[pd.AgentID]; !ok {
			loaded.agentOrder = append(loaded.agentOrder, pd.AgentID)
		}
		loaded.byAgent[pd.AgentID] = append(loaded.byAgent[pd.AgentID], u)
		loaded.count++
	}
	return loaded
}

// unusedIDs returns the IDs of every PD in every unused pool.
func unusedIDs(s *Scheduler) map[uint64]struct{} {
	ids := make(map[uint64]struct{})
	for _, pools := range s.unusedByAgent {
		for _, pool := range pools {
			for _, u := range pool {
				ids[u.probingDirectiveID] = struct{}{}
			}
		}
	}
	return ids
}

// -- unusedPD -----------------------------------------------------------------

// The memory estimate for the unused pools (15M PDs in about 600 MB) assumes
// 40 bytes per entry, so a field added carelessly must fail loudly.
func TestUnusedPDSize(t *testing.T) {
	t.Parallel()
	if got := reflect.TypeOf(unusedPD{}).Size(); got != 40 {
		t.Errorf("unusedPD is %d bytes, want 40", got)
	}
}

func TestEnumsFitUnusedPD(t *testing.T) {
	t.Parallel()
	for v := range wire.IPVersion_name {
		if v < 0 || v > math.MaxUint8 {
			t.Errorf("IPVersion %d does not fit unusedPD.ipVersion", v)
		}
	}
	for v := range wire.Protocol_name {
		if v < 0 || v > math.MaxUint8 {
			t.Errorf("Protocol %d does not fit unusedPD.protocol", v)
		}
	}
}

func TestNextHeaderVariantsSupported(t *testing.T) {
	t.Parallel()
	const supported = 3 // ICMP, UDP, ICMPv6: the cases handled in newUnusedPD and unpack
	header := (&wire.NextHeader{}).ProtoReflect().Descriptor().Oneofs().ByName("header")
	if header == nil {
		t.Fatal("NextHeader has no header oneof")
	}
	if got := header.Fields().Len(); got != supported {
		t.Errorf("NextHeader has %d variants, unusedPD supports %d: update newUnusedPD, unpack and nextHeaderKind", got, supported)
	}
}

func TestUnusedPD_HasNoPointers(t *testing.T) {
	t.Parallel()
	pointerKinds := []reflect.Kind{
		reflect.Pointer, reflect.Slice, reflect.Map, reflect.String,
		reflect.Interface, reflect.Chan, reflect.Func, reflect.UnsafePointer,
	}
	var check func(typ reflect.Type)
	check = func(typ reflect.Type) {
		switch {
		case slices.Contains(pointerKinds, typ.Kind()):
			t.Errorf("unusedPD contains a pointer-bearing %s; the GC would scan every pooled entry", typ)
		case typ.Kind() == reflect.Struct:
			for i := range typ.NumField() {
				check(typ.Field(i).Type)
			}
		case typ.Kind() == reflect.Array:
			check(typ.Elem())
		}
	}
	check(reflect.TypeOf(unusedPD{}))
}

func TestPackUnpack_RoundTrip(t *testing.T) {
	t.Parallel()
	// Above the int64 maximum, like real IDs.
	const id = uint64(18446741891296895000)

	cases := []struct {
		name     string
		version  wire.IPVersion
		addr     string
		protocol wire.Protocol
		ttl      uint8
		header   *wire.NextHeader
		wantLen  int
	}{
		{
			name: "ipv4 icmp", version: wire.IPVersion_IP_VERSION_IPV4, addr: "192.0.2.7",
			protocol: wire.Protocol_PROTOCOL_ICMP, ttl: 14, wantLen: net.IPv4len,
			header: &wire.NextHeader{Header: &wire.NextHeader_IcmpNextHeader{
				IcmpNextHeader: &wire.ICMPNextHeader{FirstHalfWord: 31916, SecondHalfWord: 7},
			}},
		},
		{
			name: "ipv4 udp", version: wire.IPVersion_IP_VERSION_IPV4, addr: "198.51.100.200",
			protocol: wire.Protocol_PROTOCOL_UDP, ttl: 255, wantLen: net.IPv4len,
			header: &wire.NextHeader{Header: &wire.NextHeader_UdpNextHeader{
				UdpNextHeader: &wire.UDPNextHeader{SourcePort: 33434, DestinationPort: 53},
			}},
		},
		{
			name: "ipv6 icmpv6", version: wire.IPVersion_IP_VERSION_IPV6, addr: "2001:db8::dead:beef",
			protocol: wire.Protocol_PROTOCOL_ICMPV6, ttl: 3, wantLen: net.IPv6len,
			header: &wire.NextHeader{Header: &wire.NextHeader_Icmpv6NextHeader{
				Icmpv6NextHeader: &wire.ICMPv6NextHeader{FirstHalfWord: math.MaxUint32, SecondHalfWord: 1},
			}},
		},
		{
			name: "ipv4 without next header", version: wire.IPVersion_IP_VERSION_IPV4, addr: "203.0.113.1",
			protocol: wire.Protocol_PROTOCOL_ICMP, ttl: 0, wantLen: net.IPv4len,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pd := makeModelPD(t, id, "agent-x", tc.version, tc.addr)
			pd.Protocol = tc.protocol
			pd.NearTTL = tc.ttl
			pd.NextHeader = tc.header

			u, err := newUnusedPD(pd, 4)
			if err != nil {
				t.Fatalf("packPD: %v", err)
			}
			got := u.unpack("agent-x")

			assertSamePD(t, got, pd, tc.wantLen)

			state := u.promote("agent-x")
			if state.evictionCount != 4 || state.issuanceProb != 1.0 || state.directive.ProbingDirectiveID != id {
				t.Errorf("promote: evictionCount=%d issuanceProb=%v id=%d",
					state.evictionCount, state.issuanceProb, state.directive.ProbingDirectiveID)
			}
		})
	}
}

func TestPackPD_EvictionCountSaturates(t *testing.T) {
	t.Parallel()
	pd := makeModelPD(t, 1, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1")

	big, err := newUnusedPD(pd, 1<<20)
	if err != nil {
		t.Fatalf("packPD: %v", err)
	}
	if big.evictionCount != math.MaxUint16 {
		t.Errorf("evictionCount = %d, want %d", big.evictionCount, math.MaxUint16)
	}
	neg, err := newUnusedPD(pd, -3)
	if err != nil {
		t.Fatalf("packPD: %v", err)
	}
	if neg.evictionCount != 0 {
		t.Errorf("evictionCount = %d, want 0", neg.evictionCount)
	}
}

func TestPackPD_Rejects(t *testing.T) {
	t.Parallel()
	valid := func() *model.ProbingDirective {
		return makeModelPD(t, 1, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1")
	}

	if _, err := newUnusedPD(nil, 0); err == nil {
		t.Error("expected an error for a nil directive")
	}

	noDst := valid()
	noDst.DestinationAddress = nil
	if _, err := newUnusedPD(noDst, 0); err == nil {
		t.Error("expected an error for a missing destination address")
	}

	badVersion := valid()
	badVersion.IPVersion = wire.IPVersion(5)
	if _, err := newUnusedPD(badVersion, 0); err == nil {
		t.Error("expected an error for an unknown ip_version")
	}

	unspecifiedVersion := valid()
	unspecifiedVersion.IPVersion = wire.IPVersion_IP_VERSION_UNSPECIFIED
	if _, err := newUnusedPD(unspecifiedVersion, 0); err == nil {
		t.Error("expected an error for an unspecified ip_version")
	}

	badProtocol := valid()
	badProtocol.Protocol = wire.Protocol(-1)
	if _, err := newUnusedPD(badProtocol, 0); err == nil {
		t.Error("expected an error for an unknown protocol")
	}
}

// -- addToPools ---------------------------------------------------------------

func TestAddToPools_UniformMixedAndExisting(t *testing.T) {
	t.Parallel()
	pack := func(id uint64, version wire.IPVersion, addr string) unusedPD {
		p, err := newUnusedPD(makeModelPD(t, id, "a", version, addr), 0)
		if err != nil {
			t.Fatalf("packPD: %v", err)
		}
		return p
	}
	v4 := wire.IPVersion_IP_VERSION_IPV4
	v6 := wire.IPVersion_IP_VERSION_IPV6

	pools := make(map[string][2][]unusedPD)

	// Uniform batch into an empty pool.
	addToPools(pools, "a", []unusedPD{pack(1, v4, "192.0.2.1"), pack(2, v4, "192.0.2.2")})
	if got := len(pools["a"][0]); got != 2 {
		t.Fatalf("v4 pool = %d, want 2", got)
	}

	// Mixed batch, onto a non-empty v4 pool.
	addToPools(pools, "a", []unusedPD{
		pack(3, v6, "2001:db8::3"), pack(4, v4, "192.0.2.4"), pack(5, v6, "2001:db8::5"),
	})
	if len(pools["a"][0]) != 3 || len(pools["a"][1]) != 2 {
		t.Errorf("pools = %d v4 / %d v6, want 3 / 2", len(pools["a"][0]), len(pools["a"][1]))
	}

	// Uniform batch onto a non-empty pool is appended, not swapped in.
	addToPools(pools, "a", []unusedPD{pack(6, v4, "192.0.2.6")})
	if got := len(pools["a"][0]); got != 4 {
		t.Errorf("v4 pool = %d, want 4", got)
	}

	// Empty batch leaves no entry behind.
	addToPools(pools, "b", nil)
	if _, ok := pools["b"]; ok {
		t.Error("expected no pool entry for an empty batch")
	}
}

// -- known-ID set -------------------------------------------------------------

func TestKnown_CoversActiveAndUnusedAtStartup(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makePDV4(1), makePDV4(2), makePDV4(3)}, 1, 3, 3)

	if len(s.known) != 3 {
		t.Fatalf("known = %d IDs, want 3", len(s.known))
	}
	for id := range s.pdMap {
		if _, ok := s.known[id]; !ok {
			t.Errorf("active PD %d missing from known", id)
		}
	}
	for id := range unusedIDs(s) {
		if _, ok := s.known[id]; !ok {
			t.Errorf("unused PD %d missing from known", id)
		}
	}
}

func TestKnown_ReleasedOnRemovalAndReinsertable(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makePDV4(1), makePDV4(2)}, 1, 3, 3)

	var unusedID uint64
	for id := range unusedIDs(s) {
		unusedID = id
	}

	s.ApplyDiff(nil, []uint64{unusedID})
	if _, ok := s.known[unusedID]; ok {
		t.Fatal("expected a PD removed from the unused pool to leave the known set")
	}

	reinsert := makeModelPD(t, unusedID, "agent-b", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.9")
	s.ApplyDiff([]*model.ProbingDirective{reinsert}, nil)
	if _, ok := s.known[unusedID]; !ok {
		t.Error("expected the re-inserted PD to be known again")
	}
	if got := len(s.unusedByAgent["agent-b"][0]); got != 1 {
		t.Errorf("agent-b unused pool = %d, want 1", got)
	}
}

func TestKnown_ReleasedOnPermanentEviction(t *testing.T) {
	t.Parallel()
	// MaxEvictions=0: a replaced PD is evicted instead of recycled.
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makePDV4(1), makePDV4(2)}, 1, 3, 0)

	var activeID uint64
	for id := range s.pdMap {
		activeID = id
	}

	s.mutex.Lock()
	replacement := s.replacePD(s.pdMap[activeID], true)
	s.mutex.Unlock()

	if replacement == nil {
		t.Fatal("expected a replacement from the unused pool")
		return
	}
	if _, ok := s.known[activeID]; ok {
		t.Error("expected the evicted PD to leave the known set")
	}
	if _, ok := s.known[replacement.directive.ProbingDirectiveID]; !ok {
		t.Error("expected the promoted PD to stay known")
	}
	if len(s.known) != 1 {
		t.Errorf("known = %d IDs, want 1", len(s.known))
	}
}

// A PD that leaves the pool and later comes back (recycled) must be
// unpackable again and keep its place in the known set.
func TestReplacePD_RecycledPDRoundTripsThroughPool(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makePDV4(1), makePDV4(2)}, 1, 3, 3)

	var first uint64
	for id := range s.pdMap {
		first = id
	}

	s.mutex.Lock()
	second := s.replacePD(s.pdMap[first], true) // first is recycled into the pool
	s.mutex.Unlock()
	if second == nil {
		t.Fatal("expected a replacement")
	}

	s.mutex.Lock()
	back := s.replacePD(second, true) // second is replaced by the recycled first
	s.mutex.Unlock()
	if back == nil {
		t.Fatal("expected the recycled PD to be drawn again")
		return
	}

	pd := back.directive
	if pd.ProbingDirectiveID != first {
		t.Fatalf("drawn id = %d, want %d", pd.ProbingDirectiveID, first)
	}
	if pd.IPVersion != wire.IPVersion_IP_VERSION_IPV4 || !pd.DestinationAddress.Equal(net.ParseIP("192.0.2.1")) {
		t.Errorf("directive changed across the pool: %+v", pd)
	}
	if back.evictionCount != 1 {
		t.Errorf("evictionCount = %d, want 1", back.evictionCount)
	}
	if len(s.known) != 2 {
		t.Errorf("known = %d IDs, want 2", len(s.known))
	}
}

func TestReadPDDiff_SkipsRemoveWithoutID(t *testing.T) {
	t.Parallel()
	path := writeDiffFile(t, [][]byte{[]byte(`{"op":"remove"}`), diffRemoveLine(7)})

	_, toRemove, skipped, err := readPDDiff(path, testLogger())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(toRemove) != 1 || toRemove[0] != 7 {
		t.Errorf("toRemove = %v, want [7]", toRemove)
	}
	if skipped != 1 {
		t.Errorf("skipped = %d, want 1", skipped)
	}
}

func TestReadPDDiff_RemoveOfIDZeroIsKept(t *testing.T) {
	t.Parallel()
	path := writeDiffFile(t, [][]byte{diffRemoveLine(0)})

	_, toRemove, skipped, err := readPDDiff(path, testLogger())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(toRemove) != 1 || toRemove[0] != 0 || skipped != 0 {
		t.Errorf("toRemove = %v, skipped = %d, want [0], 0", toRemove, skipped)
	}
}

// assertSamePD checks that got has the same fields as want, with a destination
// address of wantLen bytes.
func assertSamePD(t *testing.T, got, want *model.ProbingDirective, wantLen int) {
	t.Helper()
	if got.ProbingDirectiveID != want.ProbingDirectiveID {
		t.Errorf("id = %d, want %d", got.ProbingDirectiveID, want.ProbingDirectiveID)
	}
	if got.IPVersion != want.IPVersion || got.Protocol != want.Protocol {
		t.Errorf("version/protocol = %v/%v, want %v/%v", got.IPVersion, got.Protocol, want.IPVersion, want.Protocol)
	}
	if got.AgentID != want.AgentID {
		t.Errorf("agent = %q, want %q", got.AgentID, want.AgentID)
	}
	if got.NearTTL != want.NearTTL {
		t.Errorf("near ttl = %d, want %d", got.NearTTL, want.NearTTL)
	}
	if !got.DestinationAddress.Equal(want.DestinationAddress) || len(got.DestinationAddress) != wantLen {
		t.Errorf("destination = %v (%d bytes), want %v (%d bytes)",
			got.DestinationAddress, len(got.DestinationAddress), want.DestinationAddress, wantLen)
	}
	if want.NextHeader == nil {
		if got.NextHeader != nil {
			t.Errorf("next header = %v, want nil", got.NextHeader)
		}
	} else if !proto.Equal(got.NextHeader, want.NextHeader) {
		t.Errorf("next header = %v, want %v", got.NextHeader, want.NextHeader)
	}
}

func TestNewScheduler_RejectsPDWithUnspecifiedIPVersion(t *testing.T) {
	t.Parallel()
	_, err := NewScheduler(&SchedulerConfig{
		Seed:         0,
		IssuanceRate: 1.0,
		PDPathV4: writeSchedulerPDFile(t, []*wire.ProbingDirective{
			{ProbingDirectiveId: 1, DestinationAddress: "192.0.2.1"},
		}),
		ActiveSetSize:              2,
		ImpactThreshold:            1.0,
		ConsecutiveMissesThreshold: 3,
		MaxEvictions:               3,
	}, testLogger(), testMetrics())
	if err == nil {
		t.Fatal("expected error for a PD with an unspecified ip_version, got nil")
	}
	if !strings.Contains(err.Error(), "PD 1") {
		t.Errorf("expected the error to name the PD, got: %v", err)
	}
}

func TestApplyDiff_SkipsInsertThatCannotBeStored(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makePDV4(1)}, 1, 3, 3)
	bad := makeModelPD(t, 5, "agent-b", wire.IPVersion_IP_VERSION_UNSPECIFIED, "192.0.2.9")

	s.ApplyDiff([]*model.ProbingDirective{bad}, nil)

	if _, ok := s.known[5]; ok {
		t.Error("expected a PD that cannot be stored to stay out of the known set")
	}
	if got := len(s.unusedByAgent["agent-b"][0]); got != 0 {
		t.Errorf("agent-b unused pool = %d, want 0", got)
	}
}

// A PD that cannot be packed must not be lost silently from the accounting:
// it is evicted, and its ID is released.
func TestRecycleOrEvict_EvictsPDThatCannotBePacked(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makePDV4(1)}, 1, 3, 3)
	pd := &pdState{directive: &model.ProbingDirective{
		ProbingDirectiveID: 99,
		AgentID:            "agent-a",
		IPVersion:          wire.IPVersion_IP_VERSION_IPV4,
	}} // no destination address
	s.known[99] = struct{}{}

	s.mutex.Lock()
	s.recycleOrEvict(pd, true)
	s.mutex.Unlock()

	if _, ok := s.known[99]; ok {
		t.Error("expected the evicted PD to leave the known set")
	}
	if got := len(s.unusedByAgent["agent-a"][0]); got != 0 {
		t.Errorf("agent-a unused pool = %d, want 0", got)
	}
}

// -- responsible probing: pool probabilities ----------------------------------

// probTolerance is the precision lost by storing a probability in throttle.
const probTolerance = 1.0 / math.MaxUint16

func makeAgentPD(id uint64) *wire.ProbingDirective {
	return &wire.ProbingDirective{ProbingDirectiveId: id, AgentId: "agent-a", IpVersion: wire.IPVersion_IP_VERSION_IPV4, DestinationAddress: "192.0.2.1"}
}

func packAgentPD(t *testing.T, id uint64) unusedPD {
	t.Helper()
	u, err := newUnusedPD(makeModelPD(t, id, "agent-a", wire.IPVersion_IP_VERSION_IPV4, "192.0.2.1"), 0)
	if err != nil {
		t.Fatalf("packPD: %v", err)
	}
	return u
}

func pooledPD(t *testing.T, s *Scheduler, agentID string, id uint64) unusedPD {
	t.Helper()
	for _, pool := range s.unusedByAgent[agentID] {
		for _, u := range pool {
			if u.probingDirectiveID == id {
				return u
			}
		}
	}
	t.Fatalf("PD %d not in %s's unused pool", id, agentID)
	return unusedPD{}
}

func TestUnusedPD_IssuanceProbEncoding(t *testing.T) {
	t.Parallel()
	if got := (unusedPD{}).issuanceProb(); got != 1.0 {
		t.Errorf("zero value: issuanceProb = %v, want 1", got)
	}
	for _, p := range []float64{1, 0.5, 0.25, 0.01, 0.001} {
		var u unusedPD
		u.setIssuanceProb(p)
		if got := u.issuanceProb(); math.Abs(got-p) > probTolerance {
			t.Errorf("setIssuanceProb(%v): issuanceProb = %v", p, got)
		}
	}
	// A PD in the pool must always be drawable again.
	for _, p := range []float64{0, -1, 1e-9} {
		var u unusedPD
		u.setIssuanceProb(p)
		if got := u.issuanceProb(); got <= 0 {
			t.Errorf("setIssuanceProb(%v): issuanceProb = %v, want > 0", p, got)
		}
	}
	var u unusedPD
	u.setIssuanceProb(2)
	if got := u.issuanceProb(); got != 1.0 {
		t.Errorf("setIssuanceProb(2): issuanceProb = %v, want 1", got)
	}
}

func TestReplacePD_StoresIssuanceProbInPool(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makeAgentPD(1), makeAgentPD(2)}, 1, 3, 3)
	s.pdMap[1].issuanceProb = 0.25 // no address yet, so the refresh in replacePD keeps it

	s.mutex.Lock()
	s.replacePD(s.pdMap[1], false)
	s.mutex.Unlock()

	if got := pooledPD(t, s, "agent-a", 1).issuanceProb(); math.Abs(got-0.25) > probTolerance {
		t.Errorf("pooled issuanceProb = %v, want 0.25", got)
	}
}

// pd1's probability is last computed when it is alone on addr; pd2 and pd3
// reach addr afterwards. The probability stored with pd1 in the pool must
// reflect the three PDs, not the stale value.
func TestReplacePD_RecomputesIssuanceProbOnLeaving(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t,
		[]*wire.ProbingDirective{makeAgentPD(1), makeAgentPD(2), makeAgentPD(3), makeAgentPD(4)}, 3, 3, 3)
	addr := net.ParseIP("10.0.0.1")

	if err := s.UpdateFromFIE(makeFIEFull(1, addr, net.ParseIP("10.0.1.1"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s.pdMap[1].issuanceProb != 1.0 {
		t.Fatalf("expected pd1 alone on addr to have issuanceProb 1, got %v", s.pdMap[1].issuanceProb)
	}
	for _, id := range []uint64{2, 3} {
		if err := s.UpdateFromFIE(makeFIEFull(id, addr, net.ParseIP(fmt.Sprintf("10.0.1.%d", id)))); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	cycleDuration := float64(len(s.pdMap)) / s.config.IssuanceRate
	want := min(1.0, s.config.ImpactThreshold*cycleDuration/3)

	s.mutex.Lock()
	s.replacePD(s.pdMap[1], false)
	s.mutex.Unlock()

	if got := pooledPD(t, s, "agent-a", 1).issuanceProb(); math.Abs(got-want) > probTolerance {
		t.Errorf("pooled issuanceProb = %v, want %v", got, want)
	}
}

func TestDrawFromPool_PrefersUnthrottled(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makeAgentPD(1)}, 1, 3, 3)
	throttled := packAgentPD(t, 10)
	throttled.throttle = math.MaxUint16 // p = 0, which setIssuanceProb never stores: it can never win
	pool := []unusedPD{throttled, packAgentPD(t, 11)}

	s.mutex.Lock()
	defer s.mutex.Unlock()
	for range 100 {
		i, won := s.drawFromPool(pool)
		if !won || pool[i].probingDirectiveID != 11 {
			t.Fatalf("drew pd %d (won=%v), want the unthrottled pd 11", pool[i].probingDirectiveID, won)
		}
	}
}

func TestTakeFromPool_FallbackWhenEveryDrawFails(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makeAgentPD(1)}, 1, 3, 3)
	a, b := packAgentPD(t, 10), packAgentPD(t, 11)
	a.throttle, b.throttle = math.MaxUint16, math.MaxUint16
	s.unusedByAgent["agent-a"] = [2][]unusedPD{{a, b}}

	s.mutex.Lock()
	u := s.takeFromPool("agent-a", 0)
	s.mutex.Unlock()

	if u.probingDirectiveID != 10 && u.probingDirectiveID != 11 {
		t.Errorf("took pd %d, want pd 10 or 11", u.probingDirectiveID)
	}
	if got := len(s.unusedByAgent["agent-a"][0]); got != 1 {
		t.Errorf("pool = %d, want 1: the slot must still be filled", got)
	}
	if got := testutil.ToFloat64(s.metrics.PDsPoolFallbackTotal.WithLabelValues("agent-a", "4")); got != 1 {
		t.Errorf("PDsPoolFallbackTotal = %v, want 1", got)
	}
}

// pd1's last FIE leaves it alone on addr (p = 1); two more PDs reach addr
// before its next turn. NextPD must draw on the recomputed probability, so
// pd1 loses and pd2 takes the slot.
func TestNextPD_RecomputesIssuanceProbAtDrawTime(t *testing.T) {
	t.Parallel()
	s := newTestSchedulerWithConfig(t, []*wire.ProbingDirective{makeAgentPD(1), makeAgentPD(2)}, 1, 3, 3)
	addr := net.ParseIP("10.0.0.1")

	if err := s.UpdateFromFIE(makeFIEFull(1, addr, net.ParseIP("10.0.1.1"))); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s.pdMap[1].issuanceProb != 1.0 {
		t.Fatalf("expected pd1 alone on addr to have issuanceProb 1, got %v", s.pdMap[1].issuanceProb)
	}
	// Stand-ins for active PDs of other agents: only the count matters.
	rec := s.impactRecords[ipKey(addr)]
	rec.pds[100] = &pdState{}
	rec.pds[101] = &pdState{}

	cycleDuration := float64(len(s.pdMap)) / s.config.IssuanceRate
	want := min(1.0, s.config.ImpactThreshold*cycleDuration/3)

	s.issuancePeriod = 0
	pd := s.NextPD(context.Background())
	if pd == nil || pd.ProbingDirectiveID != 2 {
		t.Fatalf("expected pd1 to lose its draw and pd2 to replace it, got %v", pd)
	}
	if got := pooledPD(t, s, "agent-a", 1).issuanceProb(); math.Abs(got-want) > probTolerance {
		t.Errorf("pooled issuanceProb = %v, want %v", got, want)
	}
}
