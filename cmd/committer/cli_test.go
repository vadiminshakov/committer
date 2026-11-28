package main

import (
	"bytes"
	"errors"
	"flag"
	"io"
	"strings"
	"testing"

	"github.com/vadiminshakov/committer/v2/core/dto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseNodeFlagsRoleSpecificHelp(t *testing.T) {
	t.Parallel()

	coordHelp := &bytes.Buffer{}
	_, err := parseNodeFlags(roleCoordinator, []string{"-h"}, coordHelp)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
	out := coordHelp.String()
	if strings.Contains(out, "-coordinator ") || strings.Contains(out, "-coordinator=") {
		t.Fatalf("coordinator help should not list -coordinator:\n%s", out)
	}
	if !strings.Contains(out, "-cohorts") {
		t.Fatalf("coordinator help should list -cohorts:\n%s", out)
	}
	if strings.Contains(out, "-timeout") {
		t.Fatalf("coordinator help should not list -timeout:\n%s", out)
	}

	cohortHelp := &bytes.Buffer{}
	_, err = parseNodeFlags(roleCohort, []string{"-h"}, cohortHelp)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
	out = cohortHelp.String()
	if strings.Contains(out, "-cohorts") {
		t.Fatalf("cohort help should not list -cohorts:\n%s", out)
	}
	if !strings.Contains(out, "-coordinator") {
		t.Fatalf("cohort help should list -coordinator:\n%s", out)
	}
	if !strings.Contains(out, "-timeout") {
		t.Fatalf("cohort help should list -timeout:\n%s", out)
	}
}

func TestParseNodeFlagsCommittypeAlias(t *testing.T) {
	t.Parallel()

	conf, err := parseNodeFlags(roleCoordinator, []string{
		"-cohorts", "localhost:3001",
		"-committype", "three-phase",
	}, io.Discard)
	if err != nil {
		t.Fatalf("alias: %v", err)
	}
	if conf.Protocol != dto.ProtocolThreePhase {
		t.Fatalf("protocol: got %v", conf.Protocol)
	}
}

func TestParseNodeFlagsProtocolAndCLI(t *testing.T) {
	t.Parallel()

	conf, err := parseNodeFlags(roleCoordinator, []string{
		"-cohorts", "localhost:3001",
		"-protocol", "two-phase",
		"-cli",
	}, io.Discard)
	if err != nil {
		t.Fatalf("flags: %v", err)
	}
	if conf.ClientAddr != "localhost:4000" {
		t.Fatalf("CLI addr: got %q", conf.ClientAddr)
	}

	conf, err = parseNodeFlags(roleCoordinator, []string{
		"-cohorts", "localhost:3001",
		"-cli-addr", "localhost:4100",
	}, io.Discard)
	if err != nil {
		t.Fatalf("cli-addr: %v", err)
	}
	if conf.ClientAddr != "localhost:4100" {
		t.Fatalf("ClientAddr: got %q", conf.ClientAddr)
	}
}

func TestIsMissingKey(t *testing.T) {
	t.Parallel()

	if !isMissingKey(status.Error(codes.NotFound, "key not found")) {
		t.Fatal("expected NotFound to be missing")
	}
	if isMissingKey(status.Error(codes.Unavailable, "down")) {
		t.Fatal("Unavailable should not be missing")
	}
}

func TestExecuteHelpListsDemo(t *testing.T) {
	t.Parallel()

	out := &bytes.Buffer{}
	if err := execute([]string{"--help"}, out, io.Discard); err != nil {
		t.Fatalf("help: %v", err)
	}
	if !strings.Contains(out.String(), "demo") {
		t.Fatalf("help should mention demo:\n%s", out.String())
	}
}
