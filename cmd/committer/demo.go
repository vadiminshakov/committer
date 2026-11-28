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
		Role:        roleCoordinator,
		Addr:        demoCoordinatorAddr,
		Cohorts:     []string{demoCohortAddr},
		CommitType:  dto.ProtocolTwoPhase.String(),
	}, demoVizPort).Start()

	var emitter events.Emitter = collector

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

	stopCohort, err := startNode(context.Background(), cohortConf, events.NoopEmitter{})
	if err != nil {
		_ = os.RemoveAll(dataDir)

		return fmt.Errorf("start cohort: %w", err)
	}

	stopCoord, err := startNode(context.Background(), coordConf, emitter)
	if err != nil {
		_ = errors.Join(stopCohort(), os.RemoveAll(dataDir))

		return fmt.Errorf("start coordinator: %w", err)
	}

	printDemoReady(stdout, coordCLI, cohortCLI)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	defer signal.Stop(signals)

	<-signals

	return errors.Join(stopCoord(), stopCohort(), os.RemoveAll(dataDir))
}

func printDemoReady(w io.Writer, coordCLI, cohortCLI string) {
	fmt.Fprintln(w, "Demo cluster is ready (two-phase commit).")
	fmt.Fprintf(w, "  Coordinator: %s  (CLI %s)\n", demoCoordinatorAddr, coordCLI)
	fmt.Fprintf(w, "  Cohort:      %s  (CLI %s)\n", demoCohortAddr, cohortCLI)
	fmt.Fprintf(w, "  Visualization: http://localhost:%d\n", demoVizPort)
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Try:")
	fmt.Fprintln(w, "  committer put greeting hello")
	fmt.Fprintln(w, "  committer get greeting")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Press Ctrl+C to stop.")
}
