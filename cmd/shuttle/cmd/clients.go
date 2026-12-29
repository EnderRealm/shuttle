package cmd

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"shuttle/internal/ledger"
	"shuttle/internal/updater"
	"shuttle/internal/version"
	tracked "shuttle/release"
)

var clientsJSON bool

var clientsCmd = &cobra.Command{
	Use:   "clients",
	Short: "Each Weft client's name, platform, build, last-seen time and device id",
	Long: `Each Weft client that has connected to this host, most recently seen first: its
name, platform, build, last-seen time and the device id 'clients forget' takes.

Last seen is the client's last request, recorded to the minute: it can trail
that request by up to one. A client that is open but idle makes none, so it can
be connected and show an older time.

An app from before the client headers has no device id. It is listed by its
platform and address, such as macOS@100.64.0.2, with the build its User-Agent
names or an unknown one, until an updated app connects from that address.

--json also holds each client, and the weft-worker that weft.worker_bin names,
to the minimum of this build and of a release waiting to install, if any: whether
it is compatible and what it needs. The host's answer is for the shuttle that
runs this command, so ask the one installed on the host. compatible is null where
no minimum is known, as for clients on a dev build, and false for a client whose
build is unknown, which the updater holds a release for too.`,
	Args: cobra.NoArgs,
	// The ledger errors name the database; cobra printing them a second time,
	// with usage, would bury them.
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		store, err := openLedger()
		if err != nil {
			return err
		}
		defer store.Close()
		clients, err := store.WeftClients()
		if err != nil {
			return err
		}
		if clientsJSON {
			report, err := readClients(store, clients)
			if err != nil {
				return err
			}
			data, err := json.MarshalIndent(report, "", "  ")
			if err != nil {
				return err
			}
			fmt.Println(string(data))
			return nil
		}
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		for _, c := range clients {
			fmt.Fprintf(w, "%s\t%s\tbuild %s\tlast seen %s\t%s\n",
				unknownOr(c.Name), unknownOr(c.Platform), unknownOr(c.Build),
				escapeControl(c.LastSeen), escapeControl(c.Device))
		}
		return w.Flush()
	},
}

var clientsForgetCmd = &cobra.Command{
	Use:           "forget <device>",
	Short:         "Remove a retired device; one still in use is listed again by its next request",
	Args:          cobra.ExactArgs(1),
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		store, err := openLedger()
		if err != nil {
			return err
		}
		defer store.Close()
		return store.ForgetWeftClient(args[0])
	},
}

// clientsReport is the object --json prints. A field the client has not
// reported is null, and so is waiting where no release is.
type clientsReport struct {
	Host    hostNeeds              `json:"host"`
	Waiting *ledger.WaitingRelease `json:"waiting"`
	Worker  workerStatus           `json:"worker"`
	Clients []clientStatus         `json:"clients"`
}

// hostNeeds is the build of the shuttle running the command and its minimums.
type hostNeeds struct {
	Build            string `json:"build"`
	MinClientBuild   *int64 `json:"min_client_build"`
	MinWorkerVersion string `json:"min_worker_version"`
}

// workerStatus is weft.worker_bin probed now. Error is why it could not be read.
type workerStatus struct {
	Version nullString   `json:"version"`
	Error   readError    `json:"error"`
	Host    fit[string]  `json:"host"`
	Waiting *fit[string] `json:"waiting"`
}

// fit holds a client or worker to one build's minimum, both null where that
// build names none.
type fit[T int64 | string] struct {
	Compatible *bool `json:"compatible"`
	Needs      *T    `json:"needs"`
}

type clientStatus struct {
	Device   string      `json:"device"`
	Name     nullString  `json:"name"`
	Platform nullString  `json:"platform"`
	Build    nullString  `json:"build"`
	LastSeen string      `json:"last_seen"`
	Host     fit[int64]  `json:"host"`
	Waiting  *fit[int64] `json:"waiting"`
}

// readClients holds clients and the worker to this build and to the release
// waiting, by the updater's own comparisons.
func readClients(store *ledger.Store, clients []*ledger.WeftClient) (*clientsReport, error) {
	needs, err := updater.ParseManifest(tracked.Manifest)
	if err != nil {
		return nil, err
	}
	if version.MinClientBuild != "" {
		build, err := strconv.ParseInt(version.MinClientBuild, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("this build's minimum client build %q is not a number", version.MinClientBuild)
		}
		needs.Client = &build
	}
	waiting, err := updater.Waiting(store, version.Current)
	if err != nil {
		return nil, err
	}
	r := &clientsReport{
		Host:    hostNeeds{Build: version.String(), MinClientBuild: needs.Client, MinWorkerVersion: needs.Worker},
		Waiting: waiting,
		Clients: make([]clientStatus, 0, len(clients)),
	}
	worker, probeErr := updater.ProbeWorker()
	r.Worker = workerStatus{Error: readError{probeErr}, Host: workerFit(worker, needs.Worker)}
	r.Worker.Version.String, r.Worker.Version.Valid = worker, probeErr == nil
	if waiting != nil {
		against := workerFit(worker, waiting.MinWorkerVersion)
		r.Worker.Waiting = &against
	}
	for _, c := range clients {
		status := clientStatus{
			Device: c.Device, Name: nullString{c.Name}, Platform: nullString{c.Platform},
			Build: nullString{c.Build}, LastSeen: c.LastSeen, Host: clientFit(c, needs.Client),
		}
		if waiting != nil {
			against := clientFit(c, waiting.MinClientBuild)
			status.Waiting = &against
		}
		r.Clients = append(r.Clients, status)
	}
	return r, nil
}

func clientFit(c *ledger.WeftClient, minimum *int64) fit[int64] {
	if minimum == nil {
		return fit[int64]{}
	}
	compatible := updater.ClientMeets(c.Build, *minimum)
	return fit[int64]{Compatible: &compatible, Needs: minimum}
}

// workerFit reads a worker that could not be probed, "", as not compatible,
// since the updater refuses a release over one.
func workerFit(worker, minimum string) fit[string] {
	compatible := updater.CheckWorker(worker, minimum) == nil
	return fit[string]{Compatible: &compatible, Needs: &minimum}
}

func init() {
	clientsCmd.Flags().BoolVar(&clientsJSON, "json", false, "Print one JSON object rather than rows")
	clientsCmd.AddCommand(clientsForgetCmd)
	rootCmd.AddCommand(clientsCmd)
}

// unknownOr renders a field a client may not have reported.
func unknownOr(v sql.NullString) string {
	if !v.Valid {
		return "unknown"
	}
	return escapeControl(v.String)
}
