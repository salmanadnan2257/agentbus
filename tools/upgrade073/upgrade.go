package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	_ "modernc.org/sqlite"

	"github.com/staysup/agentbus/agentrow"
	"github.com/staysup/agentbus/harness"
	"github.com/staysup/agentbus/queue"
)

// upgrade is one run on the data folder home.
type upgrade struct {
	home string
	out  io.Writer
	// stopAt, in tests, fails the run before that write, from 1.
	stopAt, writes int

	now  time.Time
	keys []*key // oldest first
	byID map[string]*key
	root string
	// agentKeys are the new keys, by agent id; ended says that agent is
	// removed.
	agentKeys map[string]string
	ended     map[string]bool
}

// key is a key as 0.7.2 kept it.
type key struct {
	id, name, hash, policy string
	signIn                 bool
	created                int64
	lastUsed, revoked      sql.NullInt64
	madeBy                 string // a key's id, a turn's, or ""
}

// policyOf is the policy each key is stored with. It is the one place a key's
// policy is decided: k is a key from before, or nil for the key of an agent of
// mode ("" for a built-in one). Today every key keeps the word it had, and a
// mode still decides what its agent's turns may do (DESIGN_policy.md section
// 10 says what each key gets).
func policyOf(k *key, mode string) string {
	if k != nil {
		return k.policy
	}
	return "direct"
}

var errStopped = errors.New("stopped by a test")

func (u *upgrade) run() error {
	u.now = time.Now()
	jobs := filepath.Join(u.home, "jobs.db")
	if _, err := os.Stat(jobs); err != nil {
		return fmt.Errorf("%s holds no jobs.db: name the data folder of agentbus up or agentbus server", u.home)
	}
	// The service holds this lock while it runs. Held here, none starts
	// before this is done.
	lock, err := os.OpenFile(filepath.Join(u.home, "events.db.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("the data folder's lock could not be opened: %w", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("agentbus is running on this data folder: stop it, then run this again. Nothing was changed")
	}
	switch err := queue.CheckShape(jobs); {
	case err == nil:
		fmt.Fprintln(u.out, "This data folder is upgraded already. Nothing was changed.")
		return nil
	case !errors.Is(err, queue.ErrNotUpgraded):
		return err
	}
	db, err := open(jobs, false)
	if err != nil {
		return err
	}
	defer db.Close()
	var columns int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('api_keys') WHERE name IN ('policy', 'made_by')`).Scan(&columns); err != nil {
		return err
	}
	if columns != 2 {
		return errors.New("this data folder is from before agentbus 0.7.1: start 0.7.1 or 0.7.2 on it once, stop it, then run this again. Nothing was changed")
	}
	old, err := u.readAgents()
	if err != nil {
		return fmt.Errorf("the agents could not be read, so nothing was changed: %w", err)
	}
	saved := jobs + ".before-0.7.3-" + u.now.UTC().Format("20060102T150405.000000000")
	if _, err := db.Exec(`VACUUM INTO ?`, saved); err != nil {
		return fmt.Errorf("jobs.db could not be copied, so nothing was changed: %w", err)
	}
	if err := os.Chmod(saved, 0o600); err != nil {
		return err
	}
	fmt.Fprintf(u.out, "Copied jobs.db to %s.\n", saved)

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	said, err := u.write(tx, old)
	if err != nil {
		return fmt.Errorf("nothing was changed: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("nothing was changed: %w", err)
	}
	fmt.Fprint(u.out, said, "Done. Start agentbus again.\n")
	return nil
}

func open(path string, readOnly bool) (*sql.DB, error) {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	if readOnly {
		q.Add("_pragma", "query_only(1)")
	} else {
		q.Add("_pragma", "synchronous(FULL)")
		q.Add("_pragma", "foreign_keys(1)")
		q.Add("_txlock", "immediate")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", (&url.URL{Scheme: "file", Path: abs, RawQuery: q.Encode()}).String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// exec is one write.
func (u *upgrade) exec(tx *sql.Tx, query string, args ...any) error {
	if u.writes++; u.writes == u.stopAt {
		return errStopped
	}
	_, err := tx.Exec(query, args...)
	return err
}

// agent is one agent to store, and its row's state.
type agent struct {
	id, name, mode, state string
	data                  []byte
}

// readAgents are the agents as 0.7.2 read them from settings.db: the defaults,
// each harness on its own subscription, with the rows laid over them, then the
// other rows in their order. A default's row that is removed and says nothing is
// one the folder started without: a turn may still name its harness, so it is
// built in. A folder with no settings.db started without them all.
func (u *upgrade) readAgents() ([]agent, error) {
	path := filepath.Join(u.home, "settings.db")
	type row struct {
		data    sql.NullString
		removed bool
	}
	rows, order, created := map[string]row{}, []string{}, ""
	fresh := false
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		fresh = true
	} else {
		db, err := open(path, true)
		if err != nil {
			return nil, err
		}
		defer db.Close()
		if err := db.QueryRow(`SELECT value FROM meta WHERE key = 'created'`).Scan(&created); err != nil {
			return nil, err
		}
		rs, err := db.Query(`SELECT id, data, removed FROM agents ORDER BY ord, id`)
		if err != nil {
			return nil, err
		}
		defer rs.Close()
		for rs.Next() {
			var id string
			var r row
			if err := rs.Scan(&id, &r.data, &r.removed); err != nil {
				return nil, err
			}
			rows[id], order = r, append(order, id)
		}
		if err := rs.Err(); err != nil {
			return nil, err
		}
	}
	owner, err := u.owner()
	if err != nil {
		return nil, err
	}
	// stored is an agent's JSON with what 0.7.2 filled in as it read it: its
	// mode, its home and its owner.
	stored := func(id string, fields map[string]any) (agent, error) {
		if s, _ := fields["mode"].(string); s == "" {
			fields["mode"] = "copy"
		}
		if s, _ := fields["home"].(string); s == "" {
			fields["home"] = "person"
		}
		if o, _ := fields["owner"].(map[string]any); o == nil || o["id"] == nil || o["id"] == "" {
			fields["owner"] = map[string]any{"kind": "person", "id": owner}
		}
		b, err := json.Marshal(fields)
		name, _ := fields["name"].(string)
		mode, _ := fields["mode"].(string)
		return agent{id: id, name: name, mode: mode, data: b}, err
	}
	of := func(id string, r row) (agent, error) {
		if r.removed {
			return agent{id: id, state: agentrow.Removed}, nil
		}
		var fields map[string]any
		if err := json.Unmarshal([]byte(r.data.String), &fields); err != nil || fields["id"] != id {
			return agent{}, fmt.Errorf("the stored agent %q cannot be read", id)
		}
		return stored(id, fields)
	}
	var out []agent
	done := map[string]bool{}
	for _, name := range queue.BuiltIns() {
		h, _ := harness.Get(name)
		r, has := rows[name]
		a, err := agent{id: name, state: agentrow.BuiltIn}, error(nil)
		switch {
		case h.Info().NoModel, fresh, has && r.removed && !r.data.Valid:
		case has:
			a, err = of(name, r)
		default:
			a, err = stored(name, map[string]any{"id": name, "name": h.Info().Label, "harness": name, "access": harness.Subscription, "created": created, "updated": created})
		}
		if err != nil {
			return nil, err
		}
		out, done[name] = append(out, a), true
	}
	for _, id := range order {
		if done[id] {
			continue
		}
		a, err := of(id, rows[id])
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

// owner is the record's owner, who owns every agent that named none.
func (u *upgrade) owner() (string, error) {
	db, err := open(filepath.Join(u.home, "events.db"), true)
	if err != nil {
		return "", err
	}
	defer db.Close()
	var id string
	if err := db.QueryRow(`SELECT id FROM owner ORDER BY created LIMIT 1`).Scan(&id); err != nil {
		return "", fmt.Errorf("the record's owner could not be read: %w", err)
	}
	return id, nil
}

// write does the whole upgrade in tx, and answers what it did.
func (u *upgrade) write(tx *sql.Tx, agents []agent) (string, error) {
	if err := u.readKeys(tx); err != nil {
		return "", err
	}
	var said strings.Builder
	if err := u.writeKeys(tx, &said); err != nil {
		return "", err
	}
	if err := u.exec(tx, queue.AgentsSchema); err != nil {
		return "", err
	}
	u.agentKeys, u.ended = map[string]string{}, map[string]bool{}
	at := u.now.UnixNano()
	n := 0
	for i, a := range agents {
		id, err := queue.NewKeyID()
		if err != nil {
			return "", err
		}
		// A removed agent's key ended with it.
		var revoked any
		if a.state == agentrow.Removed {
			revoked, u.ended[a.id] = at, true
		}
		if err := u.exec(tx, `INSERT INTO api_keys (id, team, name, created, revoked, policy, made_by, agent) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			id, queue.DefaultTeam, queue.AgentKeyName(a.id), at, revoked, policyOf(nil, a.mode), u.root, a.id); err != nil {
			return "", err
		}
		var data any
		if a.data != nil {
			data = string(a.data)
		}
		if err := u.exec(tx, `INSERT INTO agents (id, ord, data, state, key, updated) VALUES (?, ?, ?, ?, ?, ?)`, a.id, i+1, data, a.state, id, at); err != nil {
			return "", err
		}
		u.agentKeys[a.id] = id
		if a.state == agentrow.Saved {
			n++
			fmt.Fprintf(&said, "Agent %s (%s, %s) has key %s.\n", a.id, a.name, a.mode, id)
		}
	}
	fmt.Fprintf(&said, "Moved %d agents from settings.db to jobs.db, each with a key of its own.\n", n)
	if err := u.placeTurnKeys(tx, &said); err != nil {
		return "", err
	}
	turns, err := u.writeTurns(tx)
	if err != nil {
		return "", err
	}
	fmt.Fprintf(&said, "Gave %d turns that wait, run or have a live on their agent's key.\n", turns)
	// The last write: the folder has the new shape.
	return said.String(), u.exec(tx, `INSERT INTO meta (key, value) VALUES (?, ?)`, queue.ShapeKey, queue.Shape)
}

func (u *upgrade) readKeys(tx *sql.Tx) error {
	rows, err := tx.Query(`SELECT id, name, key_hash, policy, signin, created, last_used, revoked, COALESCE(made_by, '') FROM api_keys ORDER BY created, rowid`)
	if err != nil {
		return err
	}
	defer rows.Close()
	u.byID = map[string]*key{}
	for rows.Next() {
		k := &key{}
		if err := rows.Scan(&k.id, &k.name, &k.hash, &k.policy, &k.signIn, &k.created, &k.lastUsed, &k.revoked, &k.madeBy); err != nil {
			return err
		}
		u.keys, u.byID[k.id] = append(u.keys, k), k
	}
	return rows.Err()
}

// writeKeys gives the keys their new table, below one root: the oldest key of
// the person's that works and is no cockpit sign-in. A revoked key would end
// every key below it, and a sign-in is evicted by later ones, so neither may be
// it. With none left, a root is made that has no value.
func (u *upgrade) writeKeys(tx *sql.Tx, said *strings.Builder) error {
	endedAt := map[string]int64{}
	for _, k := range u.keys {
		at, ended, err := u.endedAt(tx, k.id)
		if err != nil {
			return err
		}
		if ended {
			endedAt[k.id] = at
		} else if u.root == "" && !k.signIn && k.madeBy == "" {
			u.root = k.id
		}
	}
	for _, s := range []string{`DROP INDEX IF EXISTS api_keys_made_by`, `ALTER TABLE api_keys RENAME TO api_keys_before`, queue.KeysSchema} {
		if err := u.exec(tx, s); err != nil {
			return err
		}
	}
	if u.root == "" {
		id, err := queue.NewKeyID()
		if err != nil {
			return err
		}
		u.root = id
		if err := u.exec(tx, `INSERT INTO api_keys (id, team, name, created, policy) VALUES (?, ?, 'root key', ?, ?)`, id, queue.DefaultTeam, u.now.UnixNano(), policyOf(nil, "")); err != nil {
			return err
		}
		fmt.Fprintf(said, "No key of yours could be the root, so key %s was made. It has no value.\n", id)
	}
	insert := func(k *key) error {
		// A key that worked no more, since one above it was revoked, says so
		// itself now: the keys it was below are no longer above it.
		revoked := any(nil)
		if at, ended := endedAt[k.id]; ended {
			revoked = at
		}
		var madeBy, used any
		if k.id != u.root {
			madeBy = u.root
		}
		if k.lastUsed.Valid {
			used = k.lastUsed.Int64
		}
		return u.exec(tx, `INSERT INTO api_keys (id, team, name, signin, key_hash, created, last_used, revoked, policy, made_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			k.id, queue.DefaultTeam, k.name, k.signIn, k.hash, k.created, used, revoked, policyOf(k, ""), madeBy)
	}
	if r := u.byID[u.root]; r != nil {
		if err := insert(r); err != nil {
			return err
		}
		fmt.Fprintf(said, "Key %s (%s) is the root key.\n", r.id, r.name)
	}
	for _, k := range u.keys {
		if k.id == u.root {
			continue
		}
		if err := insert(k); err != nil {
			return err
		}
	}
	fmt.Fprintf(said, "Placed %d keys below it.\n", len(u.keys)-boolInt(u.byID[u.root] != nil))
	for _, s := range []string{`DROP TABLE api_keys_before`,
		// They served the walk down a revoked key's turns, which is gone.
		`DROP INDEX IF EXISTS jobs_maker_key`, `DROP INDEX IF EXISTS jobs_maker_made_by`, `DROP INDEX IF EXISTS jobs_maker_chain`,
		`DROP INDEX IF EXISTS jobs_maker_result`, `DROP INDEX IF EXISTS jobs_maker_retry`} {
		if err := u.exec(tx, s); err != nil {
			return err
		}
	}
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// endedAt says when key id stopped working, as 0.7.2 told it: when it, or any
// key above it, was revoked. The way up from a key was the key or the turn that
// made it, and from a turn its key, the turn that asked for it, the one whose
// result it delivered, the one it went on with, and the on's maker.
func (u *upgrade) endedAt(tx *sql.Tx, id string) (at int64, ended bool, err error) {
	seen := map[string]bool{"": true}
	for todo := []string{id}; len(todo) > 0; {
		ref := todo[0]
		todo = todo[1:]
		if seen[ref] {
			continue
		}
		seen[ref] = true
		if strings.HasPrefix(ref, "key_") {
			k := u.byID[ref]
			switch {
			case k == nil:
				return u.now.UnixNano(), true, nil
			case k.revoked.Valid:
				return k.revoked.Int64, true, nil
			}
			todo = append(todo, k.madeBy)
			continue
		}
		var up [5]string
		err := tx.QueryRow(`SELECT COALESCE(json_extract(links, '$.key_id'), ''), COALESCE(json_extract(links, '$.made_by'), ''), COALESCE(json_extract(links, '$.chain.by'), ''),
			COALESCE(json_extract(links, '$.result_of.turn'), ''), COALESCE(json_extract(links, '$.retry.of'), '') FROM jobs WHERE turn = ?`, ref).
			Scan(&up[0], &up[1], &up[2], &up[3], &up[4])
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return 0, false, err
		}
		todo = append(todo, up[:]...)
	}
	return 0, false, nil
}

// placeTurnKeys puts each key an agent's turn made, and those made from it,
// below that agent's key: such a key is no person's, and is held to a turn's
// rules (api/integrations.go). One whose agent is gone stays below the root, so
// it goes on working.
func (u *upgrade) placeTurnKeys(tx *sql.Tx, said *strings.Builder) error {
	n := 0
	for _, k := range u.keys {
		up := k
		for seen := map[string]bool{}; up != nil && strings.HasPrefix(up.madeBy, "key_") && !seen[up.id]; up = u.byID[up.madeBy] {
			seen[up.id] = true
		}
		if up == nil || up.madeBy == "" || strings.HasPrefix(up.madeBy, "key_") || k.id == u.root {
			continue
		}
		maker, err := u.keyOfTurn(tx, up.madeBy)
		if err != nil {
			return err
		}
		if maker == u.root {
			continue
		}
		if err := u.exec(tx, `UPDATE api_keys SET made_by = ? WHERE id = ?`, maker, k.id); err != nil {
			return err
		}
		n++
	}
	fmt.Fprintf(said, "Placed %d of them, made by agents, below their agent's key.\n", n)
	return nil
}

// keyOfTurn is the key turn acts with now: its agent's, or the root when the
// agent is gone or was never saved here.
func (u *upgrade) keyOfTurn(tx *sql.Tx, turn string) (string, error) {
	var id, h string
	err := tx.QueryRow(`SELECT COALESCE(json_extract(spec, '$.agent_id'), ''), COALESCE(json_extract(spec, '$.agent'), '') FROM jobs WHERE turn = ?`, turn).Scan(&id, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return u.root, nil
	}
	if err != nil {
		return "", err
	}
	if id == "" {
		id = h
	}
	if k := u.agentKeys[id]; k != "" && !u.ended[id] {
		return k, nil
	}
	return u.root, nil
}

// writeTurns gives each turn that is not over its second key: the turns and
// commands that wait or run, and the turns whose on is still live, since what it
// delivers is asked with that turn's key.
func (u *upgrade) writeTurns(tx *sql.Tx) (int, error) {
	rows, err := tx.Query(`SELECT id, kind, turn, COALESCE(json_extract(links, '$.chain.by'), '') FROM jobs
		WHERE turn IS NOT NULL AND kind IN ('turn', 'exec') AND (ended IS NULL OR turn IN (SELECT json_extract(maker, '$.turn') FROM ons WHERE off IS NULL))`)
	if err != nil {
		return 0, err
	}
	type job struct{ id, acts string }
	var jobs []job
	for rows.Next() {
		var id, kind, turn, asker string
		if err := rows.Scan(&id, &kind, &turn, &asker); err != nil {
			rows.Close()
			return 0, err
		}
		if kind == queue.KindExec {
			turn = asker // a command acts with the key of the turn that handed it over
		}
		jobs = append(jobs, job{id, turn})
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	for _, j := range jobs {
		k, err := u.keyOfTurn(tx, j.acts)
		if err != nil {
			return 0, err
		}
		if err := u.exec(tx, `UPDATE jobs SET spec = json_set(spec, '$.agent_key', ?) WHERE id = ?`, k, j.id); err != nil {
			return 0, err
		}
	}
	return len(jobs), nil
}
