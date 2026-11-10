# Ender Messenger SQLite bridge

`ender/messenger-sqlite` is an opt-in, **single-host** durable transport via PDO SQLite.
It supports atomic claims, time-bounded leases, automatic redelivery after a worker crash,
acknowledge/reject, retry caps and dead-letter records. It cannot provide distributed
broker semantics or exactly-once delivery. Handlers must be idempotent.

The consumer must register explicit message codecs before receiving persisted messages.
Never hydrate arbitrary PHP classes from stored strings (no `unserialize`).
The identifier provider used to read an existing queue must match the one used to write it.
Database files must live outside the web root and have restricted permissions.
All use of this bridge requires `ext-pdo_sqlite`.
