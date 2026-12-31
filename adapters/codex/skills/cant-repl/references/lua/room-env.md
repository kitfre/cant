# Room environment

Check `room.list{}` and `room.get{key="demo/status", meta=true}`. Write only your own keys with `room.set{name="demo/status", value={status="working"}, basedOn=0}` for creation or the observed revision for updates. Re-read stale bindings. Never publish secrets or leases.
