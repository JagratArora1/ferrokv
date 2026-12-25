| Setup | Command | Pipeline | Requests/s (median) | Range over runs | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|---:|---:|
| 1 node, fsync off | SET | 1 | 162,134 | 158,433 to 167,931 | 0.19 ms | 0.33 ms | 0.42 ms |
| 1 node, fsync off | SET | 16 | 1,110,066 | 1,092,842 to 1,128,641 | 0.44 ms | 0.76 ms | 1.57 ms |
| 1 node, fsync off | GET | 1 | 166,171 | 103,240 to 168,173 | 0.19 ms | 0.32 ms | 0.39 ms |
| 1 node, fsync off | GET | 16 | 1,916,647 | 1,523,065 to 2,111,544 | 0.25 ms | 0.58 ms | 1.10 ms |
| 1 node, fsync on | SET | 1 | 4,498 | 4,025 to 5,460 | 7.02 ms | 11.00 ms | 17.04 ms |
| 1 node, fsync on | SET | 16 | 86,721 | 85,948 to 88,261 | 5.39 ms | 13.77 ms | 28.70 ms |
| 1 node, fsync on | GET | 1 | 150,114 | 135,505 to 163,007 | 0.20 ms | 0.40 ms | 0.73 ms |
| 1 node, fsync on | GET | 16 | 1,805,059 | 1,699,803 to 1,962,141 | 0.26 ms | 0.59 ms | 1.70 ms |
| 3 nodes, fsync on | SET | 1 | 1,056 | 1,034 to 1,102 | 30.00 ms | 47.12 ms | 51.51 ms |
| 3 nodes, fsync on | SET | 16 | 17,349 | 16,547 to 18,572 | 28.61 ms | 48.20 ms | 74.38 ms |
| 3 nodes, fsync on | GET | 1 | 91,130 | 69,353 to 94,697 | 0.33 ms | 0.73 ms | 2.32 ms |
| 3 nodes, fsync on | GET | 16 | 1,028,747 | 1,025,995 to 1,068,131 | 0.46 ms | 1.21 ms | 3.13 ms |
