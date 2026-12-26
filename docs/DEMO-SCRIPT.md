# Demo video script (2 to 3 minutes)

Recorded on 2026-12-26 by a script (D-036): <https://www.jagratarora.com/videos/ferrokv-demo.mp4>.
The recorded version follows this outline, with its own wording.

Setup before recording: release builds done, two terminals and a browser, a
large font. Say only what the screen shows.

| Time | Show | Say |
|---|---|---|
| 0:00 | Project site, top of the page | ferrokv is a Redis-compatible store in Rust. The Raft underneath is written from scratch. |
| 0:15 | `ferrokv-dashboard --nodes 5`, then the dashboard | Five real processes on this machine. One is the leader. |
| 0:30 | `redis-cli -p <a follower's port>`: `SET greeting hello`, `GET greeting` (the dashboard lists the ports) | I am talking to a follower. It forwards to the leader, so any client works against any node. |
| 0:50 | Dashboard: kill the leader, wait for the new one, `GET greeting` again | The others notice, elect a new leader, and the write is still there. |
| 1:10 | Dashboard: cut the leader off, then heal | A leader without a majority steps down, so it cannot serve stale data. |
| 1:25 | The end of a chaos report (`report.md`) | This does it for five minutes with ten clients, then checks the whole history for linearizability. |
| 1:45 | `/sim` on the project site: seed 7, kill the leader, cut a link | The same Raft code in a simulator, in the browser. One seed decides everything, so any failure replays exactly. |
| 2:10 | Terminal: the replay command the page shows, and the same hash | Same seed, same hash, natively. |
| 2:25 | README results table | These numbers come from committed raw files, with the commands next to them. |
| 2:40 | Repository | Code, design notes and decisions are here. |

Before recording: run the whole script once, check that the results table
exists, and close anything that shows private data.
