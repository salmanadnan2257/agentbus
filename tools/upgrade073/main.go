// Command upgrade073 gives a data folder of agentbus 0.7.1 or 0.7.2 the shape
// 0.7.3 reads. A person runs it once, with agentbus stopped:
//
//	go run github.com/staysup/agentbus/tools/upgrade073@main ~/.local/share/agentbus
//
// What it does, all in jobs.db and in one transaction:
//
//   - the agents move there from settings.db, and each gets a key of its own;
//     a default agent that was only worked out before (codex, say) is stored;
//   - the first key becomes the root, and every other key is made by it. A key
//     an agent's turn made is made by that agent's key instead, if the agent is
//     still there, so it is held to what it was held to before;
//   - every turn still waiting or running, and every turn whose on is still
//     live, gets its agent's key.
//
// A stop at any point leaves jobs.db as it was, so it is safe to run again. A
// second run changes nothing. It copies jobs.db beside itself first. settings.db
// is only read: its agents stay there, and nothing reads them any more. It
// prints ids, names and counts, never a key's value: control keeps none.
//
// Nothing else in AgentBus knows the older shape.
package main

import (
	"fmt"
	"io"
	"os"
)

func main() {
	if len(os.Args) != 2 || os.Args[1] == "-h" || os.Args[1] == "--help" {
		fmt.Fprintln(os.Stderr, "usage: upgrade073 DATA-FOLDER\n\nThe data folder of agentbus up or agentbus server, such as ~/.local/share/agentbus. Stop agentbus first.")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "upgrade073: "+err.Error())
		os.Exit(1)
	}
}

func run(home string, out io.Writer) error { return (&upgrade{home: home, out: out}).run() }
