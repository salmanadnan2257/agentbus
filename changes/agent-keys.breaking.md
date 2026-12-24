- **Upgrade your data once.** Stop `agentbus up`, run `go run
  github.com/staysup/agentbus/tools/upgrade073@main` with your data folder
  (`~/.local/share/agentbus`), then start again. It copies `jobs.db` first. It
  gives every agent a key, and changes nothing any agent or key may do. Until
  then this release does not start on the folder.
- **Every agent has a key of its own,** made with it. The agent's turns act with
  it, and every turn's record names it. It has no value, so nothing can use it
  from outside. `GET /api/v0/keys` lists it, and an agent's reply has `key_id`.
- **A revoke is simple.** The key and every key made below it are refused from
  their next use. Turns that run finish. A revoke no longer stops them: stop
  them yourself after a leak.
- **Your first key is the root.** Revoking it ends every key and every agent.
- **Removing an agent ends its key,** and every key and agent made below it. A
  turn that names it gets 403, not 400.
- **`made_by` is always a key.** For what an agent's turn made, it is that
  agent's key.
