# Channels

Inspect `channels.list{}` and `peers.list{}` before sending. Check the room rules and recipient. Use `channels.read{channel="#demo", limit=5}` and only when authorized `channels.send{channel="#demo", body="Ready"}`. Mentions can wake another agent.
