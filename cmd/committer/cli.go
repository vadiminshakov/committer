package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/vadiminshakov/committer/v2/cmd/committer/internal/cliapi"
	"github.com/vadiminshakov/committer/v2/core/coordinator"
	"github.com/vadiminshakov/committer/v2/core/dto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// CLI subcommands.
	cmdPut = "put"
	cmdGet = "get"
)

// Positional argument counts for CLI subcommands.
const (
	putArgCount = 2
	getArgCount = 1
)

// defaultCLITimeout bounds every CLI request unless -timeout overrides it.
const defaultCLITimeout = 5 * time.Second

// getRetryInterval is the initial backoff while waiting for a cohort to apply
// a recently committed transaction.
const getRetryInterval = 20 * time.Millisecond

// defaultAddrs match the README example: put goes to the coordinator,
// get to the cohort.
var defaultAddrs = map[string]string{cmdPut: defaultCoordinatorAddr, cmdGet: defaultCohortAddr}

type cliFlags struct {
	addr    string
	cliAddr string
	timeout time.Duration
}

func runCLICommand(command string, args []string, stdout, stderr io.Writer) error {
	flags, positional, err := parseCLIFlags(command, args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}

	if err != nil {
		return err
	}

	target, err := cliTarget(flags.addr, flags.cliAddr)
	if err != nil {
		return err
	}

	cli, err := cliapi.Dial(target)
	if err != nil {
		return fmt.Errorf("connect to %s (CLI for %s): %w", target, flags.addr, err)
	}

	defer func() {
		_ = cli.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	displayAddr := flags.addr
	if flags.cliAddr != "" {
		displayAddr = flags.cliAddr
	}

	if err := invokeCLIOperation(cli, command, positional, stdout, ctx); err != nil {
		return fmt.Errorf("%s at %s failed: %s%s",
			command, displayAddr, cliErrorMessage(err), hintForCLIError(command, err))
	}

	return nil
}

// parseCLIFlags parses the flags and positional arguments of a CLI subcommand.
func parseCLIFlags(command string, args []string, stderr io.Writer) (*cliFlags, []string, error) {
	flagset := flag.NewFlagSet("committer "+command, flag.ContinueOnError)
	flagset.SetOutput(stderr)

	flags := &cliFlags{}
	flagset.StringVar(&flags.addr, "addr", defaultAddrs[command],
		"protocol -addr of the node; the CLI dials its port + 1000 (put: a coordinator, get: a cohort)")
	flagset.StringVar(&flags.cliAddr, "cli-addr", "",
		"client API address of the node; overrides the default -addr port + 1000")
	flagset.DurationVar(&flags.timeout, "timeout", defaultCLITimeout, "request deadline, e.g. 5s or 500ms")

	flagset.Usage = func() {
		suffix := map[string]string{cmdPut: "KEY VALUE", cmdGet: "KEY"}[command]
		fmt.Fprintf(stderr, "Usage: committer %s [flags] %s\n", command, suffix)
		flagset.PrintDefaults()
	}
	if err := flagset.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, nil, err //nolint:wrapcheck // sentinel handled by the caller
		}

		return nil, nil, fmt.Errorf("parse flags: %w", err)
	}

	expected := map[string]int{cmdPut: putArgCount, cmdGet: getArgCount}[command]
	if err := checkArgCount(flagset, command, expected); err != nil {
		return nil, nil, err
	}

	if flags.timeout <= 0 {
		return nil, nil, errors.New("-timeout must be positive")
	}

	if flagset.Arg(0) == "" {
		return nil, nil, errors.New("key must not be empty")
	}

	return flags, flagset.Args(), nil
}

func checkArgCount(flagset *flag.FlagSet, command string, expected int) error {
	got := flagset.NArg()
	if got == expected {
		return nil
	}

	flagset.Usage()

	msg := fmt.Sprintf("%s requires %d arguments, got %d", command, expected, got)
	if got > expected {
		msg += "; flags must precede arguments"
	}

	return errors.New(msg)
}

func cliTarget(addr, cliAddr string) (string, error) {
	if cliAddr != "" {
		if err := dto.Addr(cliAddr).Validate(); err != nil {
			return "", fmt.Errorf("invalid -cli-addr flag: %w", err)
		}

		return cliAddr, nil
	}

	if err := dto.Addr(addr).Validate(); err != nil {
		return "", fmt.Errorf("invalid -addr flag: %w", err)
	}

	target, err := clientAddr(addr)
	if err != nil {
		return "", fmt.Errorf("invalid -addr flag: %w", err)
	}

	return target, nil
}

// invokeCLIOperation executes one CLI subcommand and prints its result.
// CLI API errors already carry operation context, so they pass through unwrapped.
//
//nolint:wrapcheck
func invokeCLIOperation(
	cli *cliapi.Client,
	command string,
	positional []string,
	stdout io.Writer,
	ctx context.Context,
) error {
	switch command {
	case cmdPut:
		height, err := cli.Commit(ctx, positional[0], []byte(positional[1]))
		if err != nil {
			return err
		}

		fmt.Fprintf(stdout, "OK (transaction %d)\n", height)
	case cmdGet:
		value, err := getWithRetry(ctx, cli, positional[0])
		if err != nil {
			return err
		}

		fmt.Fprintln(stdout, string(value))
	default:
		return fmt.Errorf("unknown CLI command %q", command)
	}

	return nil
}

// getWithRetry waits for a cohort to apply a recently committed value.
// put returns once the COMMIT decision is durable; cohorts apply it
// asynchronously, so an immediate get may miss.
func getWithRetry(ctx context.Context, cli *cliapi.Client, key string) ([]byte, error) {
	interval := getRetryInterval

	var lastErr error

	for {
		value, err := cli.Get(ctx, key)
		if err == nil {
			return value, nil
		}

		lastErr = err
		if !isMissingKey(err) {
			return nil, fmt.Errorf("get %q: %w", key, err)
		}

		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()

			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, fmt.Errorf("%w; key may still be applying on the cohort — retry get", lastErr)
			}

			return nil, fmt.Errorf("%w: %w", lastErr, ctx.Err())
		case <-timer.C:
		}

		if interval < 200*time.Millisecond {
			interval *= 2
		}
	}
}

func isMissingKey(err error) bool {
	if status.Code(err) == codes.NotFound {
		return true
	}

	return strings.Contains(cliErrorMessage(err), "key not found")
}

// hintForCLIError suggests likely causes for common CLI failures.
func hintForCLIError(command string, err error) string {
	if errors.Is(err, coordinator.ErrAborted) {
		return "; the transaction was aborted and can be retried"
	}

	hint := ""
	code := status.Code(err)

	switch code {
	case codes.Unavailable:
		hint = "; check that the node serves the CLI (-cli or -cli-addr) and the address matches"
	case codes.DeadlineExceeded:
		hint = "; check node connectivity or increase -timeout"
	case codes.NotFound:
		if command == cmdGet {
			hint = "; the key is missing, or the cohort has not applied it yet — retry get"
		}
	case codes.FailedPrecondition:
		if command == cmdPut {
			hint = "; check the coordinator address and its cohorts"
		}
	default:
		// No hint for other codes.
	}

	if command == cmdPut && (code == codes.DeadlineExceeded || code == codes.Unavailable) {
		hint += "; the transaction outcome may be unknown"
	}

	return hint
}

// cliErrorMessage drops the gRPC wrapping from status errors.
func cliErrorMessage(err error) string {
	if rpcStatus, ok := status.FromError(err); ok {
		return rpcStatus.Message()
	}

	return err.Error()
}
