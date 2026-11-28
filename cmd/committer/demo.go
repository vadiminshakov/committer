package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/vadiminshakov/committer/v2/cmd/committer/internal/viz"
	"github.com/vadiminshakov/committer/v2/core/dto"
	"github.com/vadiminshakov/committer/v2/events"
)

const (
	demoCoordinatorAddr = defaultCoordinatorAddr
	demoCohortAddr      = defaultCohortAddr
	demoVizPort         = 8080
)

// runDemo starts one cohort and one coordinator with the CLI and visualization
// enabled, prints the next steps, and stops on a signal.
func runDemo(stdout, stderr io.Writer) error {
	dataDir, err := os.MkdirTemp("", "committer-demo-")
	if err != nil {
		return fmt.Errorf("create demo data dir: %w", err)
	}

	slog.SetDefault(slog.New(slog.NewTextHandler(stderr, nil)))

	cohortCLI, err := clientAddr(demoCohortAddr)
	if err != nil {
		return err
	}

	coordCLI, err := clientAddr(demoCoordinatorAddr)
	if err != nil {
		return err
	}

	collector := viz.NewCollector(nil)
	viz.NewServer(collector, viz.Node{
		Role:       roleCoordinator,
		Addr:       demoCoordinatorAddr,
		Cohorts:    []string{demoCohortAddr},
		CommitType: dto.ProtocolTwoPhase.String(),
	}, demoVizPort).Start()

	stopCohort, stopCoord, err := startDemoNodes(dataDir, collector)
	if err != nil {
		_ = os.RemoveAll(dataDir)

		return err
	}

	printDemoReady(stdout, coordCLI, cohortCLI)

	signals := make(chan os.Signal, 1)

	signal.Notify(signals, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	defer signal.Stop(signals)

	<-signals

	return errors.Join(stopCoord(), stopCohort(), os.RemoveAll(dataDir))
}

// startDemoNodes starts the demo cohort and coordinator. On failure it stops
// whatever already started and reports the error.
func startDemoNodes(dataDir string, emitter events.Emitter) (stopCohort, stopCoord func() error, err error) {
	cohortCLI, err := clientAddr(demoCohortAddr)
	if err != nil {
		return nil, nil, err
	}

	coordCLI, err := clientAddr(demoCoordinatorAddr)
	if err != nil {
		return nil, nil, err
	}

	cohortConf := &nodeConfig{
		Role:        roleCohort,
		Addr:        demoCohortAddr,
		ClientAddr:  cohortCLI,
		Coordinator: demoCoordinatorAddr,
		Protocol:    dto.ProtocolTwoPhase,
		DataDir:     filepath.Join(dataDir, "cohort"),
	}

	coordConf := &nodeConfig{
		Role:       roleCoordinator,
		Addr:       demoCoordinatorAddr,
		ClientAddr: coordCLI,
		Cohorts:    []string{demoCohortAddr},
		Protocol:   dto.ProtocolTwoPhase,
		DataDir:    filepath.Join(dataDir, "coordinator"),
		VizPort:    demoVizPort,
	}

	stopCohort, err = startNode(context.Background(), cohortConf, events.NoopEmitter{})
	if err != nil {
		return nil, nil, fmt.Errorf("start cohort: %w", err)
	}

	stopCoord, err = startNode(context.Background(), coordConf, emitter)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("start coordinator: %w", err), stopCohort())
	}

	return stopCohort, stopCoord, nil
}

func printDemoReady(out io.Writer, coordCLI, cohortCLI string) {
	fmt.Fprintln(out, "Demo cluster is ready (two-phase commit).")
	fmt.Fprintf(out, "  Coordinator: %s  (CLI %s)\n", demoCoordinatorAddr, coordCLI)
	fmt.Fprintf(out, "  Cohort:      %s  (CLI %s)\n", demoCohortAddr, cohortCLI)
	fmt.Fprintf(out, "  Visualization: http://localhost:%d\n", demoVizPort)
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Try:")
	fmt.Fprintln(out, "  committer put greeting hello")
	fmt.Fprintln(out, "  committer get greeting")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Press Ctrl+C to stop.")
}
