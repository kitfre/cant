# Background jobs

Start authorized work with `task = background.start{script="cargo", args={"test"}}`. A receipt is not success. Check `jobs.list{activeOnly=true}` or `jobs.tail{id=task.id}`. `background.output{id=task.id}` advances the cursor. Cancel only your own work with `jobs.cancel{id=task.id}`.
