---
id: generic-commands
sidebar_label: Generic
title: Generic API
slug: generic
---

## Connection Commands

### AUTH

#### Syntax

```bash
    AUTH <placeholderforpassword>
```

Authenticates the connection.

#### Resp Reply

Simple string reply: OK, or an error if the password, or username/password pair, is invalid.

**Security notice:**

Only use strong and long passwords so an attack is infeasible. A better way to manage authentication will be using the ACL feature.

---

### ECHO

#### Syntax

```bash
    ECHO <message>
```

Returns message.

#### Resp Reply

Bulk string reply: the given string.

---

### HELLO

#### Syntax

```bash
    HELLO [protover [AUTH username password] [SETNAME clientname]]
```

Switch to a different protocol, optionally authenticating and setting the connection's name, or provide a contextual client report.

When called with the optional `protover` argument, this command switches the protocol to the specified version and also accepts the following options:

`AUTH <username> <password>`: directly authenticate the connection in addition to switching to the specified protocol version. This makes calling AUTH before HELLO unnecessary when setting up a new connection. Note that the username can be set to "default" to authenticate against a server that does not use ACLs, but rather the simpler requirepass mechanism of Redis prior to version 6.
`SETNAME <clientname>`: this is the equivalent of calling CLIENT SETNAME.

#### Resp Reply

Map reply: a list of server properties. Simple error reply: if the protover requested does not exist.

---

### PING

#### Syntax

```bash
    PING key
```

Returns PONG if no argument is provided, otherwise return a copy of the argument as a bulk string.

#### Resp Reply

Any of the following:

* Simple string reply: PONG when no argument is provided.
* Bulk string reply: the provided argument.

---

### QUIT

#### Syntax

```bash
    QUIT
```

Ask the server to close the connection. The connection is close when all pending replies have been written to the client.

#### Resp Reply

Simple string reply: OK.

---

### SELECT

#### Syntax

```bash
    SELECT
```

Select the Redis logical database having the specified zero-based numeric index. New connections always use the database 0.

#### Resp Reply

Simple string reply: OK.

---

## Generic Commands

### DEL

#### Syntax

```bash
    DEL key [key ...]
```

Removes the specified keys. A key is ignored if it does not exist.

#### Resp Reply

Integer reply: the number of keys that were removed.

---

### EXISTS

#### Syntax

```bash
    EXISTS key [key ...]
```

Determines whether one or more keys exist. If the same existing key is mentioned in the arguments multiple times, it will be counted multiple times. So if foo exists, EXISTS foo foo will return 2.

#### Resp Reply

Integer reply: the number of keys that exist from those specified as arguments.

---

### TOUCH

#### Syntax

```bash
    TOUCH key [key ...]
```

Accesses the specified keys without returning their values. Missing and expired keys are ignored.
Each occurrence of an existing key is counted, including duplicates. Works with strings and collection values
without changing their values or expiration times.

Garnet does not track per-key last-access times or implement access-based LRU/LFU eviction. TOUCH uses the
normal read path, but does not update an idle-time or access-frequency counter.

#### Resp Reply

Integer reply: the number of specified keys that exist.

---

### EXPIRE

#### Syntax

```bash
    EXPIRE key seconds [NX | XX | GT | LT]
```

Set a timeout on key in seconds. After the timeout has expired, the key will automatically be deleted.

The EXPIRE command supports a set of options:

* `NX` -- Set expiry only when the key has no expiry
* `XX` -- Set expiry only when the key has an existing expiry
* `GT` -- Set expiry only when the new expiry is greater than current one
* `LT` -- Set expiry only when the new expiry is less than current one

The GT, LT and NX options are mutually exclusive.

#### Resp Reply

One of the following:

* Integer reply: 0 if the timeout was not set; for example, the key doesn't exist, or the operation was skipped because of the provided arguments.
* Integer reply: 1 if the timeout was set.

---

### EXPIREAT

#### Syntax

```bash
    EXPIREAT key seconds [NX | XX | GT | LT]
```

Set a timeout on key using absolute Unix timestamp (seconds since January 1, 1970) in seconds. After the timestamp, the key will automatically be deleted.

The EXPIREAT command supports a set of options:

* `NX` -- Set expiry only when the key has no expiry
* `XX` -- Set expiry only when the key has an existing expiry
* `GT` -- Set expiry only when the new expiry is greater than current one
* `LT` -- Set expiry only when the new expiry is less than current one

The GT, LT and NX options are mutually exclusive.

#### Resp Reply

One of the following:

* Integer reply: 0 if the timeout was not set; for example, the key doesn't exist, or the operation was skipped because of the provided arguments.
* Integer reply: 1 if the timeout was set.

---

### EXPIRETIME

#### Syntax

```bash
    EXPIRETIME key
```

Returns the absolute Unix timestamp (since January 1, 1970) in seconds at which the given key will expire.

#### Resp Reply

One of the following:

* Integer reply: Expiration Unix timestamp in milliseconds.
* Integer reply: -1 if the key exists but has no associated expiration time.
* Integer reply: -2 if the key does not exist.

---

### KEYS

#### Syntax

```bash
    KEYS pattern
```

Returns all keys matching pattern.

**Warning:** consider KEYS as a command that should only be used in production environments with extreme care. It may ruin performance when it is executed against large databases. 

Examples of supported patterns:

* h?llo matches hello, hallo and hxllo
* h*llo matches hllo and heeeello
* h[ae]llo matches hello and hallo, but not hillo
* h[^e]llo matches hallo, hbllo, ... but not hello
* h[a-b]llo matches hallo and hbllo

Use \ to escape special characters if you want to match them verbatim.

The `*` wildcard matches zero or more bytes, and `?` matches exactly one byte.
Glob matching uses constant auxiliary space and has worst-case `O(P * N)` work
per comparison, where `P` is the pattern length and `N` is the key or member length.
Long patterns can therefore make scans expensive even when few matches are returned.

#### Resp Reply

Array reply: a list of keys matching pattern.

---

### MIGRATE

**TODO: Verify syntax and functionality**

#### Resp Reply

---

### PERSIST

#### Syntax

```bash
    PERSIST key
```

Removes the existing timeout on a key, turning the key from volatile (a key with an expire set) to persistent (a key that will never expire as no timeout is associated).

#### Resp Reply

---
### PEXPIRE

#### Syntax

```bash
    PEXPIRE key milliseconds [NX | XX | GT | LT]
```

This command works exactly like [EXPIRE](#expire) but the time to live of the key is specified in milliseconds instead of seconds.

#### Resp Reply

One of the following:

* Integer reply: 0 if key does not exist or does not have an associated timeout.
* Integer reply: 1 if the timeout has been removed.

---

### PEXPIRETIME

#### Syntax

```bash
    PEXPIRETIME key
```

Returns the absolute Unix timestamp (since January 1, 1970) in milliseconds at which the given key will expire.

#### Resp Reply

One of the following:

* Integer reply: Expiration Unix timestamp in milliseconds.
* Integer reply: -1 if the key exists but has no associated expiration time.
* Integer reply: -2 if the key does not exist.

---

### PEXPIREAT

#### Syntax

```bash
    PEXPIREAT key seconds [NX | XX | GT | LT]
```

Set a timeout on key using absolute Unix timestamp (seconds since January 1, 1970) in milliseconds. After the timestamp, the key will automatically be deleted.

The PEXPIREAT command supports a set of options:

* `NX` -- Set expiry only when the key has no expiry
* `XX` -- Set expiry only when the key has an existing expiry
* `GT` -- Set expiry only when the new expiry is greater than current one
* `LT` -- Set expiry only when the new expiry is less than current one

The GT, LT and NX options are mutually exclusive.

#### Resp Reply

One of the following:

* Integer reply: 0 if the timeout was not set; for example, the key doesn't exist, or the operation was skipped because of the provided arguments.
* Integer reply: 1 if the timeout was set.

---

### PTTL

#### Syntax

```bash
    PTTL  key
```

Like [TTL](#ttl) this command returns the remaining time to live of a key that has an expire set, with the sole difference that TTL returns the amount of remaining time in seconds while PTTL returns it in milliseconds.

#### Resp Reply

One of the following:

* Integer reply: TTL in milliseconds.
* Integer reply: -1 if the key exists but has no associated expiration.
* Integer reply: -2 if the key does not exist.

---

### RENAME

#### Syntax

```bash
    RENAME key newkey
```

Renames key to newkey. It returns an error when key does not exist. If newkey already exists it is overwritten, when this happens RENAME executes an implicit [DEL](#del) operation.

#### Resp Reply

Simple string reply: OK.

---

### RENAMENX

#### Syntax

```bash
    RENAMENX key newkey
```

Renames key to newkey if newkey does not yet exist. It returns an error when key does not exist.

#### Resp Reply

One of the following:

* Integer reply: 1 if key was renamed to newkey.
* Integer reply: 0 if newkey already exists.

---

### SCAN

#### Syntax

```bash
    SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
```

Iterates over the keys that exist in the store and returns only the ones matching the selected filters.

**The MATCH option**
It is possible to only iterate elements matching a given glob-style pattern, similarly to the behavior of the [KEYS](#keys) command that takes a pattern as its only argument.


**The TYPE option**
You can use the TYPE option to ask SCAN to only return objects that match a given type, allowing you to iterate through the database looking for keys of a specific type.

**The COUNT option**

The default COUNT value is 10, but the user is free to change it.

#### Resp Reply

Array reply: specifically, an array with two elements.

* The first element is a Bulk string reply that represents an unsigned 64-bit number, the cursor.
* The second element is an Array reply with the names of scanned keys.

---

### TTL

#### Syntax

```bash
    TTL key
```

Returns the remaining time to live of a key that has a timeout. 

#### Resp Reply

One of the following:

* Integer reply: TTL in seconds.
* Integer reply: -1 if the key exists but has no associated expiration.
* Integer reply: -2 if the key does not exist.

---
### TYPE

#### Syntax

```bash
    TYPE key
```

Returns the string representation of the type of the value stored at key. The different types that can be returned are: string, list, set, zset, and hash.

#### Resp Reply

Simple string reply: the type of key, or none when key doesn't exist.

---
### UNLINK

#### Syntax

```bash
```

This command is very similar to [DEL](#del): it removes the specified keys. Just like [DEL](#del) a key is ignored if it does not exist. However the command performs the actual memory reclaiming in a different thread, so it is not blocking, while [DEL](#del) is. 

#### Resp Reply

Integer reply: the number of keys that were unlinked.

---

### WAIT

#### Syntax

```bash
    WAIT numreplicas timeout
```

Blocks the current client until all of its previous write commands have reached at least `numreplicas` replicas, or until `timeout` milliseconds have passed. A timeout of 0 blocks until the replicas are reached, and the largest timeout accepted is 2147483647 milliseconds (about 24.8 days).

The command returns the number of replicas reached, whether the requested number was met or the timeout expired, so a timeout is not an error.

A replica counts as reached once the primary has sent it the AOF up to the point where `WAIT` was called. Replicas do not acknowledge what they receive, so the count reflects data sent to the replica rather than data it has applied.

Inside a transaction or a script, `WAIT` does not block and returns the current count. A blocked `WAIT` can be ended early with `CLIENT UNBLOCK`, which makes it return the current count, or an error when `ERROR` is given. Calling `WAIT` on a replica returns an error.

#### Resp Reply

Integer reply: the number of replicas reached by all the writes performed in the context of the current connection.

---

### DUMP

> [!IMPORTANT]  
> DUMP currently only supports string types without lzf compression

#### Syntax

```bash
DUMP mykey
```

Serialize the value stored at key in a Redis-specific format and return it to the user. The returned value can be synthesized back into a Redis key using the [RESTORE](#restore) command.

#### Resp Reply

String reply: The serialization format is opaque and non-standard, however it has a few semantic characteristics:

- It contains a 64-bit checksum that is used to make sure errors will be detected. The [RESTORE](#restore) command makes sure to check the checksum before synthesizing a key using the serialized value.
- Values are encoded in the same format used by RDB.
- An RDB version is encoded inside the serialized value, so that different Redis versions with incompatible RDB formats will refuse to process the serialized value.

---

### RESTORE

> [!IMPORTANT]  
> RESTORE currently only supports string types without lzf compression

#### Syntax

```bash
restore mykey 0 "\x00\x0evallllllllllll\x0b\x00|\xeb\xe2|\xd2.\xfa7"
```

Create a key associated with a value that is obtained by deserializing the provided serialized value (obtained via [DUMP](#dump)).

If ttl is 0 the key is created without any expire, otherwise the specified expire time (in milliseconds) is set.

#### Resp Reply

Simple string reply: OK.

---




