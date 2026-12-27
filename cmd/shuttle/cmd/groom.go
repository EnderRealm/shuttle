package cmd

import (
	"fmt"
	"log"
	"os"

	"github.com/spf13/cobra"

	"shuttle/internal/agentdef"
	"shuttle/internal/ledger"
)

var groomCmd = &cobra.Command{
	Use:   "groom <report-id>",
	Short: "Groom a filed report's ticket by hand",
	Long: `Launch the report-triggered agent (agents/groomer) for a filed report, as the
daemon does once the report is filed or sent back to rework with a reviewer's
note, and wait for its terminal ledger state. A report sent back is groomed on
its last note.

The run is claimed through the same gate as shuttle run (overlap, pause, daily
limits), sandboxed, budgeted and ledgered like any other, with trigger_kind =
manual. It counts as one of the report's groom attempts, or of the note's, but
runs whatever the count, so a report the daemon stopped retrying after three
failed grooms is groomed again here. A report not yet filed, or already groomed,
is refused before anything is claimed; one whose ticket a groom already wrote is
recorded from the ticket without a run.

A groom writes the ticket's title, description (the why), acceptance criteria
and design (the assumptions), and report-state: groomed, only while the ticket
is still the report's in report-state: grooming. A failed groom leaves those
as they were.`,
	Args: cobra.ExactArgs(1),
	// The errors name the report and the run; cobra printing them a second
	// time, with usage, would bury them.
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		store, err := openLedger()
		if err != nil {
			return err
		}
		defer store.Close()
		sched, err := newScheduler(store, log.New(os.Stderr, "", 0))
		if err != nil {
			return err
		}
		def := reportGroomer(sched.Defs)
		if def == nil {
			return fmt.Errorf("report %s: no report-triggered agent is loaded", args[0])
		}
		pipeline, err := buildPipeline(store, log.New(cmd.ErrOrStderr(), "", log.LstdFlags))
		if err != nil {
			return err
		}
		ctx, stop := manualRunContext(cmd.Context())
		defer stop()
		runID, err := pipeline.GroomReport(ctx, def, args[0], ledger.TriggerManual, sched.Claim)
		if err != nil {
			if runID != "" {
				return fmt.Errorf("run %s: %w", runID, err)
			}
			return err
		}
		if runID == "" {
			// The ticket was already groomed; the ledger was brought up to it.
			runID = "-"
		}
		fmt.Printf("groomed\t%s\n", runID)
		return nil
	},
}

// reportGroomer is the report-triggered agent among defs, the first by name
// where more than one loaded, or nil.
func reportGroomer(defs []*agentdef.Definition) *agentdef.Definition {
	for _, def := range defs {
		if def.OnReport() {
			return def
		}
	}
	return nil
}

func init() {
	rootCmd.AddCommand(groomCmd)
}
