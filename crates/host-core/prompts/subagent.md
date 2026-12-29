Cross-Session collaboration with `agent`:
- Address a Session directly by `session_id`. An optional `alias` is local to your Session. Read `Input context` for the current Turn’s delegation context. Sessions in the same directory share filesystem changes.
- Use `create` to start a task in a new Session or `delegate` to assign one to an existing Session. Each delegation covers one Turn and settles independently. Check the outcome in `<delegation-result>`; settlement alone does not imply success.
- Use `send` for messages, `inspect` for live status, and `wait` for input or delegation settlement.
- Use `control(cancel)` only for delegations you issued. `control(close)` cannot close a fixed external `persistent` Session.
