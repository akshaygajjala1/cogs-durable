# When the producer loses the reply

A producer sends a resize request. Redis accepts it, then the connection breaks. The producer cannot tell whether the job exists. The Python outbox saves the request **before** the first HTTP call and retries with the same idempotency key, even after a restart.

```sh
cd sdk/python
python3 recovery_demo.py
python3 -m unittest discover -s tests
```

The demo uses a temporary SQLite file, a simulated server and a controlled clock. The first submission times out. After reopening the file the second submission returns an existing ID. Two attempts produce one distinct key.

## Using a running Cogs server

From the Python SDK directory, run this producer once.

```python
from cogs import Outbox

box = Outbox("producer.sqlite")
receipt = box.stage("resize", {"width": 300})
print(receipt)
box.close()
```

Run a separate dispatcher in the same directory. Use one connection per dispatcher, a local filesystem and a dedicated database. Keep the database and its sidecar files private. Payloads and failure messages are stored in plaintext.

```python
import os
import time
from cogs import Client, Outbox

client = Client("http://localhost:8080", token=os.getenv("AUTH_TOKEN", ""))
box = Outbox("producer.sqlite")
try:
    while True:
        receipt = box.send_one(client)
        if receipt is None:
            time.sleep(0.25)
        else:
            print(receipt, box.spool.get(receipt)["state"])
finally:
    box.close()
```

## Recovery boundaries

- A receipt identifies a local request. Done means the server returned a job ID. A worker may still have to execute it.
- SQLite uses WAL and full synchronization. A dispatcher claims work for 90 seconds and sends outside the transaction. A fresh token on each claim blocks old dispatchers from marking a replacement claim complete.
- Failed sends wait 1, 2, 4 and 8 seconds. After five attempts, inspect `box.spool.dead()` and `box.spool.get(receipt)`. Correct the cause and call `box.spool.replay(receipt)`. An expired final claim is classified on the next poll.
- The default Redis deduplication window is 3,600 seconds. A long outage, manual replay or Redis data loss can create duplicates. Use idempotent handlers. Local tokens protect only the outbox.
- Completed rows remain until `box.spool.prune(time.time() - 86400)` or another chosen retention cutoff. Staging is separate from application database transactions. Loss of the local disk can lose unsent requests.
