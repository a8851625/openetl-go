| Pipelines | Median rows/s | Max RSS p95 MiB | Queue high-water | In-flight records | In-flight bytes | Median sum pipeline wait s | Wait count |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 2034.8 | 66.7 | 169 | 171 | 131070 | 11.69 | 393 |
| 2 | 3934.0 | 75.5 | 169 | 171 | 131071 | 24.04 | 786 |
| 4 | 7379.3 | 84.7 | 169 | 171 | 131072 | 51.66 | 1580 |
| 8 | 11056.3 | 109.4 | 169 | 171 | 131072 | 137.8 | 3172 |

Three trials each, 25000 rows per pipeline, 512-byte values. Wait time sums pipeline stalls, so it can exceed wall-clock time. Input limits256 records/131072 bytes, batch64 records/65536 bytes. The whole app uses2CPU/1GiB/GOMAXPROCS2 with default diagnostic sampling10 and real SQLite retention. Plain MergeTree append, CH HTTP,20ms INSERT delay; this is not a general machine-wide pipeline count.
