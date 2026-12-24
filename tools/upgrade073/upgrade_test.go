package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/staysup/agentbus/agents"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/queue"
)

// fixture names what the 0.7.1 folder holds (testdata/makefixture.go.txt).
type fixture struct {
	Agents, Sessions, Keys map[string]string
	On, Waiting            string
}

// folder071 is a data folder agentbus 0.7.1 wrote: agents of the three modes,
// one of them removed, a default agent never changed and one removed, keys made
// by keys and by turns, one revoked with a key below it, a cockpit sign-in, a
// turn that waits and a live on.
func folder071(t *testing.T) (string, fixture) {
	t.Helper()
	home := t.TempDir()
	f, err := os.Open("testdata/v071.tar.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var fx fixture
	for r := tar.NewReader(z); ; {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return home, fx
		}
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == "fixture.json" {
			if err := json.Unmarshal(b, &fx); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.WriteFile(filepath.Join(home, filepath.Base(h.Name)), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// change runs statements on jobs.db, to shape a folder.
func change(t *testing.T, home string, stmts ...string) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(home, "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(s, err)
		}
	}
}

// dump is everything database file holds: its schema and every row.
func dump(t *testing.T, file string) string {
	t.Helper()
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var b strings.Builder
	query := func(q string) (first []string) {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(q, err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]any, len(cols))
			for i := range vals {
				vals[i] = new(any)
			}
			if err := rows.Scan(vals...); err != nil {
				t.Fatal(err)
			}
			for i, v := range vals {
				fmt.Fprintf(&b, "%v|", *v.(*any))
				if i == 0 {
					first = append(first, fmt.Sprint(*v.(*any)))
				}
			}
			b.WriteByte('\n')
		}
		return first
	}
	for _, table := range query(`SELECT name, sql FROM sqlite_master WHERE type = 'table' ORDER BY name`) {
		query(`SELECT * FROM "` + table + `" ORDER BY 1, 2`)
	}
	return b.String()
}

func openQueue(t *testing.T, home string) *queue.Queue {
	t.Helper()
	q, err := queue.Open(filepath.Join(home, "jobs.db"), nil, "own_0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	return q
}

func upgraded(t *testing.T, home string) string {
	t.Helper()
	var out bytes.Buffer
	if err := run(home, &out); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// The upgrade keeps every agent as it was and gives each a key of its own, puts
// every key that worked below one root and leaves it working, and keeps ended
// what had ended. This build refuses the folder before it, and reads it after.
func TestUpgradeKeepsAgentsAndKeys(t *testing.T) {
	t.Parallel()
	home, fx := folder071(t)
	path := filepath.Join(home, "jobs.db")
	if _, err := queue.Open(path, nil, "own_0123456789abcdef"); !errors.Is(err, queue.ErrNotUpgraded) {
		t.Fatalf("this build on the older folder: %v, want ErrNotUpgraded", err)
	}
	before := dump(t, path)
	upgraded(t, home)
	copies, _ := filepath.Glob(path + ".before-*")
	if len(copies) != 1 || dump(t, copies[0]) != before {
		t.Errorf("the copy beside jobs.db: %v, want one that holds what it held", copies)
	}

	q := openQueue(t, home)
	keys := map[string]queue.Key{}
	list, err := q.Keys(queue.DefaultTeam)
	if err != nil {
		t.Fatal(err)
	}
	root := ""
	for _, k := range list {
		keys[k.ID] = k
		if k.MadeBy == "" {
			root += k.Name
		}
	}
	if root != "first key" {
		t.Errorf("the keys made by none: %q, want the first key alone", root)
	}
	saved, err := agents.Open(q, event.Owner{Kind: event.OwnerPerson, ID: "own_0123456789abcdef"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	modes := map[string]string{}
	for _, a := range saved.List() {
		modes[a.Name] = a.Mode
		if k := keys[a.KeyID]; k.Agent != a.ID || keys[k.MadeBy].Name != "first key" {
			t.Errorf("%s's key %+v, want its own, made by the root", a.Name, k)
		}
		if a.Owner.ID == "" || a.Home != agents.HomePerson || a.Created.IsZero() {
			t.Errorf("%s: owner %q home %q created %v", a.Name, a.Owner.ID, a.Home, a.Created)
		}
	}
	if len(modes) != 4 || modes["Lead"] != "direct" || modes["Builder"] != "copy" || modes["Boxed"] != "sandbox" || modes["Codex"] != "copy" {
		t.Errorf("agents after the upgrade: %v", modes)
	}
	for _, id := range []string{fx.Agents["Gone"], "agy"} {
		if _, err := saved.Resolve(ids.AgentID(id)); !errors.Is(err, agents.ErrRemoved) {
			t.Errorf("the removed agent %s: %v, want removed", id, err)
		}
	}
	// A harness the folder started without an agent for still runs by name.
	if a, err := saved.Resolve("claude"); err != nil || a.ID != "" || a.Harness != "claude" {
		t.Errorf("claude by name: %+v %v", a, err)
	}
	byName := map[string]queue.Key{}
	for _, k := range list {
		byName[k.Name] = k
	}
	for _, n := range []string{"script", "child", "made by Gone", "cockpit, Dec 24"} {
		if k, ok := byName[n]; !ok || keys[k.MadeBy].Name != "first key" {
			t.Errorf("key %q: %+v listed %v, want it to work below the root", n, k, ok)
		}
	}
	if k := byName["made by Lead"]; keys[k.MadeBy].Agent != ids.AgentID(fx.Agents["Lead"]) {
		t.Errorf("the key Lead's turn made is made by %+v, want Lead's key", keys[k.MadeBy])
	}
	for _, n := range []string{"leaked", "below leaked"} {
		if err := q.Live(queue.DefaultTeam, fx.Keys[n]); !errors.Is(err, queue.ErrTreeRevoked) {
			t.Errorf("key %q, ended before the upgrade: %v, want it ended", n, err)
		}
	}
	j, err := q.JobByTurn(queue.DefaultTeam, fx.Waiting)
	if err != nil || j.State != queue.Queued || keys[j.Spec.AgentKey].Agent != ids.AgentID(fx.Agents["Lead"]) || j.Links.KeyID != fx.Keys["script"] {
		t.Errorf("the waiting turn: %s, keys %q and %q (%v), want script's and Lead's", j.State, j.Links.KeyID, j.Spec.AgentKey, err)
	}
	if ons, err := q.ListOns(queue.DefaultTeam); err != nil || len(ons) != 4 || ons[3].ID != fx.On { // control's own three first
		t.Errorf("ons: %+v %v", ons, err)
	}
}

// A second run says so and changes nothing, nor does it make another copy.
func TestASecondRunChangesNothing(t *testing.T) {
	t.Parallel()
	home, _ := folder071(t)
	upgraded(t, home)
	path := filepath.Join(home, "jobs.db")
	once := dump(t, path)
	files, _ := os.ReadDir(home)
	if out := upgraded(t, home); !strings.Contains(out, "Nothing was changed") {
		t.Errorf("the second run says %q", out)
	}
	again, _ := os.ReadDir(home)
	if dump(t, path) != once || len(files) != len(again) {
		t.Error("the second run changed the folder")
	}
}

// Stopped before any one of its writes, the upgrade leaves jobs.db as it was,
// so no agent is ever without a key, and the next run does all of it.
func TestAStopBetweenAnyTwoWrites(t *testing.T) {
	t.Parallel()
	home, _ := folder071(t)
	path := filepath.Join(home, "jobs.db")
	before := dump(t, path)
	stops := 0
	for at := 1; ; at++ {
		u := &upgrade{home: home, out: io.Discard, stopAt: at}
		err := u.run()
		if err == nil {
			break
		}
		if !errors.Is(err, errStopped) {
			t.Fatalf("stopped before write %d: %v", at, err)
		}
		stops++
		if dump(t, path) != before {
			t.Fatalf("stopped before write %d: jobs.db changed", at)
		}
	}
	if stops < 30 {
		t.Errorf("%d stops, want one before each write", stops)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var without int
	if err := db.QueryRow(`SELECT COUNT(*) FROM agents a LEFT JOIN api_keys k ON k.id = a.key AND k.agent = a.id WHERE k.id IS NULL`).Scan(&without); err != nil || without != 0 {
		t.Errorf("%d agents without a key (%v)", without, err)
	}
	openQueue(t, home)
}

// While agentbus holds the folder, the upgrade refuses and changes nothing.
func TestRefusesWhileTheServiceRuns(t *testing.T) {
	t.Parallel()
	home, _ := folder071(t)
	lock, err := os.OpenFile(filepath.Join(home, "events.db.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	before := dump(t, filepath.Join(home, "jobs.db"))
	files, _ := os.ReadDir(home)
	if err := run(home, io.Discard); err == nil || !strings.Contains(err.Error(), "agentbus is running") {
		t.Fatalf("with the service running: %v", err)
	}
	after, _ := os.ReadDir(home)
	if dump(t, filepath.Join(home, "jobs.db")) != before || len(after) != len(files) {
		t.Error("a refused upgrade changed the folder")
	}
}

// The root is the first key that still works and is no cockpit sign-in: a
// revoked one would end every agent, and a sign-in is evicted later. With none
// left, a root with no value is made, and the sign-in goes on working.
func TestTheRootIsAKeyThatWorks(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		stmts []string
		root  string
	}{
		{"the first key revoked", []string{
			`UPDATE api_keys SET revoked = created + 1 WHERE name = 'first key'`,
			`UPDATE api_keys SET made_by = NULL WHERE name IN ('script', 'cockpit, Dec 24')`}, "script"},
		{"only a sign-in left", []string{
			`UPDATE api_keys SET revoked = created + 1 WHERE signin = 0`,
			`UPDATE api_keys SET made_by = NULL WHERE signin = 1`}, "root key"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			home, _ := folder071(t)
			change(t, home, c.stmts...)
			upgraded(t, home)
			q := openQueue(t, home)
			list, err := q.Keys(queue.DefaultTeam)
			if err != nil {
				t.Fatal(err)
			}
			root, signIn, own := "", false, 0
			for _, k := range list {
				if k.MadeBy == "" {
					root = k.Name
				}
				signIn = signIn || strings.HasPrefix(k.Name, "cockpit")
				if k.Agent != "" {
					own++
				}
			}
			if root != c.root || !signIn || own < 6 {
				t.Errorf("root %q, the sign-in works %v, %d agents' keys work; want root %q, and all of them", root, signIn, own, c.root)
			}
		})
	}
}

// A folder older than 0.7.1 is refused with what to do first.
func TestRefusesAnOlderFolder(t *testing.T) {
	t.Parallel()
	home, _ := folder071(t)
	change(t, home, `DROP INDEX IF EXISTS api_keys_made_by`, `ALTER TABLE api_keys DROP COLUMN made_by`)
	if err := run(home, io.Discard); err == nil || !strings.Contains(err.Error(), "start 0.7.1 or 0.7.2 on it once") {
		t.Fatalf("an older folder: %v", err)
	}
}
