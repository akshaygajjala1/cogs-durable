# Local recovery checks

macOS 26.6 on arm64. The Python suite ran from source with the system Python 3.9.6. The packaged SDK declares Python 3.10+.

| Command from repository root | Observed |
| --- | --- |
| `(cd sdk/python && python3 -m unittest discover -s tests)` | 12 passed |
| `(cd sdk/python && python3 recovery_demo.py)` | Ready after the dropped reply, done after restart, two attempts and one key |
| `node --test demo/simulation.test.cjs` with Node 26.15.0 | 3 passed |

The SQLite tests include a child process exiting without cleanup and four independent connections claiming 100 jobs. The HTTP tests use simulated responses. The Node tests exercise the visual simulation.

The Go leader tests and Redis worker chaos suite require a separate run. No service throughput, power-loss guarantee or measured failover time is claimed here.
