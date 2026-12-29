package ledger

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// WeftClientSeenInterval is how old a client's stored last-seen must be before
// a request that changes nothing else rewrites it. It bounds a client's writes
// to one a minute, so last_seen trails the client's last request by up to that.
const WeftClientSeenInterval = time.Minute

// WeftClient is one row of weft_clients. A NULL column is one the client has
// not reported in a form the host could read.
type WeftClient struct {
	Device                string
	Name, Platform, Build sql.NullString
	LastSeen              string
}

// WeftClientReport is what one request said of the client that made it; ""
// is a field it did not say. Device is "" for an app from before the client
// headers, which is then known by its platform and IP alone.
type WeftClientReport struct {
	Device, Name, Platform, Build, IP string
}

// weftClientAddress keys a client that reported no device id. The "@" keeps it
// apart from every device id, which holds letters, digits and "-" alone
// (weft-service/v2 §4.4).
func weftClientAddress(platform, ip string) string { return platform + "@" + ip }

func (r WeftClientReport) key() string {
	if r.Device != "" {
		return r.Device
	}
	return weftClientAddress(r.Platform, r.IP)
}

// over is the row r leaves in place of held, nil for none, and whether that is
// worth a write. A field an identified client did not report keeps what is held.
func (r WeftClientReport) over(held *WeftClient, now time.Time) (*WeftClient, bool) {
	next := &WeftClient{Device: r.key(), Name: nullString(r.Name), Platform: nullString(r.Platform),
		Build: nullString(r.Build), LastSeen: now.UTC().Format(time.RFC3339)}
	if held == nil {
		return next, true
	}
	if r.Device != "" {
		for _, field := range []struct{ next, held *sql.NullString }{
			{&next.Name, &held.Name}, {&next.Platform, &held.Platform}, {&next.Build, &held.Build},
		} {
			if !field.next.Valid {
				*field.next = *field.held
			}
		}
	}
	seen, err := time.Parse(time.RFC3339, held.LastSeen)
	return next, err != nil || now.Sub(seen) >= WeftClientSeenInterval ||
		next.Name != held.Name || next.Platform != held.Platform || next.Build != held.Build
}

// RecordWeftClient records the client r reports. The row is read before any
// transaction opens, so a request that changes nothing takes no write lock, and
// read from the ledger rather than a cache, so one `shuttle clients forget`
// removed in another process is recorded again by the client's next request.
//
// An identified client's write also removes the row its platform and IP were
// listed under before its app sent a device id.
func (s *Store) RecordWeftClient(r WeftClientReport) error {
	now := s.now()
	held, err := weftClient(s.db, r.key())
	if err != nil {
		return err
	}
	if _, due := r.over(held, now); !due {
		return nil
	}
	return s.withTx(func(tx *sql.Tx) error {
		// Read again under the write lock: a concurrent request of the same
		// client may have written a field this one did not report.
		held, err := weftClient(tx, r.key())
		if err != nil {
			return err
		}
		next, due := r.over(held, now)
		if !due {
			return nil
		}
		if _, err := tx.Exec(`INSERT OR REPLACE INTO weft_clients(device,name,platform,build,last_seen) VALUES(?,?,?,?,?)`,
			next.Device, next.Name, next.Platform, next.Build, next.LastSeen); err != nil {
			return err
		}
		if r.Device == "" {
			return nil
		}
		_, err = tx.Exec(`DELETE FROM weft_clients WHERE device=?`, weftClientAddress(next.Platform.String, r.IP))
		return err
	})
}

// weftClient reads device's row, nil for none.
func weftClient(q querier, device string) (*WeftClient, error) {
	c := &WeftClient{Device: device}
	err := q.QueryRow(`SELECT name,platform,build,last_seen FROM weft_clients WHERE device=?`, device).
		Scan(&c.Name, &c.Platform, &c.Build, &c.LastSeen)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return c, err
}

// WeftClients lists every client, most recently seen first.
func (s *Store) WeftClients() ([]*WeftClient, error) {
	rows, err := s.db.Query(`SELECT device,name,platform,build,last_seen FROM weft_clients ORDER BY last_seen DESC, device`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var clients []*WeftClient
	for rows.Next() {
		var c WeftClient
		if err := rows.Scan(&c.Device, &c.Name, &c.Platform, &c.Build, &c.LastSeen); err != nil {
			return nil, err
		}
		clients = append(clients, &c)
	}
	return clients, rows.Err()
}

// ForgetWeftClient removes device's row. Nothing remembers the removal, so a
// client still in use is listed again by its next request.
func (s *Store) ForgetWeftClient(device string) error {
	res, err := s.db.Exec(`DELETE FROM weft_clients WHERE device=?`, device)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("client %q: not listed", device)
	}
	return nil
}
