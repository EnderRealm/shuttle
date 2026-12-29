package cmd

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"text/tabwriter"

	"github.com/spf13/cobra"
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
names or an unknown one, until an updated app connects from that address.`,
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
			report := clientsReport{Clients: make([]clientStatus, 0, len(clients))}
			for _, c := range clients {
				report.Clients = append(report.Clients, clientStatus{
					Device: c.Device, Name: nullString{c.Name}, Platform: nullString{c.Platform},
					Build: nullString{c.Build}, LastSeen: c.LastSeen,
				})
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
// reported is null.
type clientsReport struct {
	Clients []clientStatus `json:"clients"`
}

type clientStatus struct {
	Device   string     `json:"device"`
	Name     nullString `json:"name"`
	Platform nullString `json:"platform"`
	Build    nullString `json:"build"`
	LastSeen string     `json:"last_seen"`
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
