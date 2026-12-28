package cmd

import (
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"shuttle/internal/weftremote"
)

// exitWorkerIncompatible is worker-check's exit for a worker this Shuttle
// cannot read. A check that could not run exits 1, as a usage error does and
// as a Shuttle too old to have the command does; 2 is a Go panic's.
const exitWorkerIncompatible = 3

var workerCheckCmd = &cobra.Command{
	Use:   "worker-check <worker-bin> <fixtures>...",
	Short: "Check that this Shuttle can read a weft-worker build",
	Long: `Hold a weft-worker build to what this Shuttle reads: the daemon's own version
probe of <worker-bin>, and the daemon's own decoding of that build's
weft-worker/v2 event fixtures (docs/releasing.md).

Each <fixtures> is a file of events, or a directory whose worker-*.ndjson are
read (weft's docs/service-v2). worker-commands.ndjson holds the host's commands
and is skipped. It needs no daemon, starts no run and writes nothing.

Exits 0 when everything read, 3 when the worker or an event is one this Shuttle
cannot read, and 1 when the check could not run: no such worker or fixture, or
no events in one. Every refusal is printed, one line each.`,
	Args:          cobra.MinimumNArgs(2),
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		check := weftremote.CheckWorker(args[0], args[1:])
		problems := check.Refused
		for _, unchecked := range check.Unchecked {
			problems = append(problems, "not checked: "+unchecked)
		}
		if len(problems) == 0 {
			fmt.Fprintf(cmd.OutOrStdout(), "%s is readable: %d events in %d fixtures\n",
				escapeControl(check.Version), check.Events, check.Fixtures)
			return nil
		}
		err := errors.New(strings.Join(problems, "\n"))
		if len(check.Refused) > 0 {
			return exitError{code: exitWorkerIncompatible, error: err}
		}
		return err
	},
}

func init() {
	rootCmd.AddCommand(workerCheckCmd)
}
