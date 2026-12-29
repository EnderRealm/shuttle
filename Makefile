.PHONY: dev install

# dev builds the shuttle binary locally for running unreleased changes.
dev:
	go build -o ./shuttle ./cmd/shuttle

# install puts the binary where the launchd daemon resolves it (design §13). The
# flag lets this dev build migrate the live ledger (docs/releasing.md, "Dev builds").
install:
	mkdir -p $(HOME)/.local/bin
	go build -ldflags "-X shuttle/internal/version.LiveLedgerMigration=allowed" -o $(HOME)/.local/bin/shuttle ./cmd/shuttle
