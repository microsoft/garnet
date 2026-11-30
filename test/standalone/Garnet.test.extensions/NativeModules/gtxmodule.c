// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

/*
 * gtxmodule: a native module written against the Valkey module API (valkeymodule.h), used to test the parts of
 * Garnet's native module host that go beyond commands and data types: blocking clients, thread-safe contexts,
 * keyspace notifications, server events, scans, configuration parameters, INFO, command metadata, ACL and client
 * information, authentication callbacks, command filters, cluster messages, the file descriptor event loop and the
 * key API's silence towards keyspace events.
 *
 * It registers no data type, so it can be unloaded.
 */

#define _GNU_SOURCE
#include "valkeymodule.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* ------------------------------------------------------------------ shared state (module main thread only) */

#define MAX_EVENTS 64

typedef struct EventCount {
    char name[48];
    long long count;
} EventCount;

static EventCount KeyEvents[MAX_EVENTS];
static int KeyEventCount = 0;
static char LastEventKey[256];

static long long SrvFlushStart = 0, SrvFlushEnd = 0, SrvPersistStart = 0, SrvPersistEnd = 0, SrvLoading = 0;
static long long SrvConfig = 0, SrvModule = 0, SrvSwapDb = 0, SrvClientConnected = 0, SrvClientDisconnected = 0;
static long long SrvCron = 0, SrvShutdown = 0, SrvRole = 0;
static long long SrvReplicaOnline = 0, SrvReplicaOffline = 0, SrvLinkUp = 0, SrvLinkDown = 0;
static char LastConfigName[128];

static ValkeyModuleCtx *Detached = NULL;
static pthread_t MainThread;
static long long OffMainThreadCalls = 0;

static int CfgFlag = 0;
static long long CfgLimit = 0;
static ValkeyModuleString *CfgName = NULL;
static int CfgMode = 0;
static long long CfgApplied = 0;

static ValkeyModuleCommandFilter *Filter = NULL;
static long long FilterCalls = 0;

static char ClusterLastSender[41];
static char ClusterLastMessage[256];
static long long ClusterReceived = 0;

static long long UnloadCalls = 0;
static long long UserChanged = 0;
static long long BlockedOnKeys = 0;

/* Everything the host calls in a module must arrive on the thread that ran OnLoad. */
static void CheckMainThread(void) {
    if (!pthread_equal(pthread_self(), MainThread)) OffMainThreadCalls++;
}

static void CountEvent(const char *name) {
    for (int i = 0; i < KeyEventCount; i++) {
        if (strcmp(KeyEvents[i].name, name) == 0) {
            KeyEvents[i].count++;
            return;
        }
    }
    if (KeyEventCount < MAX_EVENTS) {
        snprintf(KeyEvents[KeyEventCount].name, sizeof(KeyEvents[KeyEventCount].name), "%s", name);
        KeyEvents[KeyEventCount].count = 1;
        KeyEventCount++;
    }
}

/* ------------------------------------------------------------------ blocking clients */

typedef struct BlockJob {
    ValkeyModuleBlockedClient *bc;
    long long delay_ms;
    char key[128];
    int reply_from_thread;
} BlockJob;

/* The reply callback: the private data is the string the background thread produced. */
static int Block_Reply(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    CheckMainThread();
    char *result = ValkeyModule_GetBlockedClientPrivateData(ctx);
    if (!ValkeyModule_IsBlockedReplyRequest(ctx)) return ValkeyModule_ReplyWithError(ctx, "ERR not a reply request");
    return ValkeyModule_ReplyWithSimpleString(ctx, result ? result : "null");
}

static int Block_Timeout(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    CheckMainThread();
    if (!ValkeyModule_IsBlockedTimeoutRequest(ctx)) return ValkeyModule_ReplyWithError(ctx, "ERR not a timeout request");
    return ValkeyModule_ReplyWithSimpleString(ctx, "timedout");
}

static void Block_FreePrivdata(ValkeyModuleCtx *ctx, void *privdata) {
    VALKEYMODULE_NOT_USED(ctx);
    free(privdata);
}

/* Background thread: wait, increment the key under the module lock, then unblock the client with the new value. */
static void *Block_Thread(void *arg) {
    BlockJob *job = arg;
    usleep((useconds_t)(job->delay_ms * 1000));

    ValkeyModuleCtx *ctx = ValkeyModule_GetThreadSafeContext(job->bc);
    char *result = malloc(64);
    snprintf(result, 64, "error");

    ValkeyModule_ThreadSafeContextLock(ctx);
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "INCR", "c!", job->key);
    if (reply && ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_INTEGER)
        snprintf(result, 64, "value:%lld", ValkeyModule_CallReplyInteger(reply));
    if (reply) ValkeyModule_FreeCallReply(reply);
    ValkeyModule_ThreadSafeContextUnlock(ctx);

    if (job->reply_from_thread) {
        /* No reply callback: what is written to the thread-safe context is the client's reply */
        ValkeyModule_ReplyWithSimpleString(ctx, result);
        ValkeyModule_FreeThreadSafeContext(ctx);
        free(result);
        ValkeyModule_UnblockClient(job->bc, NULL);
    } else {
        ValkeyModule_FreeThreadSafeContext(ctx);
        ValkeyModule_UnblockClient(job->bc, result);
    }
    free(job);
    return NULL;
}

/* GTX.BLOCK key delay_ms [timeout_ms] [THREADREPLY]: block the client; a thread increments key and unblocks it. */
static int Block_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 3) return ValkeyModule_WrongArity(ctx);
    long long delay, timeout = 0;
    if (ValkeyModule_StringToLongLong(argv[2], &delay) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR invalid delay");
    int from_thread = 0;
    for (int i = 3; i < argc; i++) {
        size_t len;
        const char *arg = ValkeyModule_StringPtrLen(argv[i], &len);
        if (strcasecmp(arg, "THREADREPLY") == 0) from_thread = 1;
        else if (ValkeyModule_StringToLongLong(argv[i], &timeout) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR invalid timeout");
    }

    ValkeyModuleBlockedClient *bc = ValkeyModule_BlockClient(ctx, from_thread ? NULL : Block_Reply, Block_Timeout, Block_FreePrivdata, timeout);
    if (bc == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR cannot block here");

    /* In a script or a transaction the handle is already aborted and the error reply has been produced */
    if (ValkeyModule_GetContextFlags(ctx) & (VALKEYMODULE_CTX_FLAGS_MULTI | VALKEYMODULE_CTX_FLAGS_LUA)) {
        ValkeyModule_UnblockClient(bc, NULL);
        return VALKEYMODULE_OK;
    }

    BlockJob *job = calloc(1, sizeof(*job));
    job->bc = bc;
    job->delay_ms = delay;
    job->reply_from_thread = from_thread;
    size_t klen;
    const char *key = ValkeyModule_StringPtrLen(argv[1], &klen);
    snprintf(job->key, sizeof(job->key), "%.*s", (int)klen, key);

    pthread_t tid;
    if (pthread_create(&tid, NULL, Block_Thread, job) != 0) {
        free(job);
        ValkeyModule_AbortBlock(bc);
        return ValkeyModule_ReplyWithError(ctx, "ERR cannot start a thread");
    }
    pthread_detach(tid);
    return VALKEYMODULE_OK;
}

/* Reply callback of a client blocked on a list key: served only if an element can be popped. */
static int BlockKeys_Reply(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argc);
    CheckMainThread();
    ValkeyModuleString *ready = ValkeyModule_GetBlockedClientReadyKey(ctx);
    if (ready == NULL) return VALKEYMODULE_ERR;

    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "LPOP", "s!", argv[1]);
    if (reply == NULL) return VALKEYMODULE_ERR;
    if (ValkeyModule_CallReplyType(reply) != VALKEYMODULE_REPLY_STRING) {
        ValkeyModule_FreeCallReply(reply);
        return VALKEYMODULE_ERR; /* nothing to pop: keep waiting */
    }
    ValkeyModule_ReplyWithCallReply(ctx, reply);
    ValkeyModule_FreeCallReply(reply);
    return VALKEYMODULE_OK;
}

/* GTX.BLPOP key timeout_ms: pop from a list, waiting for an element. */
static int BlockKeys_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    long long timeout;
    if (ValkeyModule_StringToLongLong(argv[2], &timeout) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR invalid timeout");

    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "LPOP", "s!", argv[1]);
    if (reply && ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_STRING) {
        ValkeyModule_ReplyWithCallReply(ctx, reply);
        ValkeyModule_FreeCallReply(reply);
        return VALKEYMODULE_OK;
    }
    if (reply) ValkeyModule_FreeCallReply(reply);

    if (ValkeyModule_BlockClientOnKeys(ctx, BlockKeys_Reply, Block_Timeout, NULL, timeout, &argv[1], 1, NULL) == NULL)
        return ValkeyModule_ReplyWithError(ctx, "ERR cannot block here");
    BlockedOnKeys++;
    return VALKEYMODULE_OK;
}

/* GTX.SIGNAL key: tell the host the key may now serve the clients blocked on it. */
static int Signal_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_SignalKeyAsReady(ctx, argv[1]);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* ------------------------------------------------------------------ background work without a client */

typedef struct BgJob {
    char key[128];
    char value[128];
    int oneshot;
} BgJob;

/* Runs on the module's main thread; uses the detached context as a general-purpose context. */
static void OneShot_Callback(void *user_data) {
    BgJob *job = user_data;
    CheckMainThread();
    ValkeyModuleCallReply *reply = ValkeyModule_Call(Detached, "SET", "cc!", job->key, job->value);
    if (reply) ValkeyModule_FreeCallReply(reply);
    free(job);
}

static void *Bg_Thread(void *arg) {
    BgJob *job = arg;
    if (job->oneshot) {
        ValkeyModule_EventLoopAddOneShot(OneShot_Callback, job);
        return NULL;
    }

    ValkeyModuleCtx *ctx = ValkeyModule_GetDetachedThreadSafeContext(Detached);
    ValkeyModule_ThreadSafeContextLock(ctx);
    ValkeyModuleString *keyname = ValkeyModule_CreateString(ctx, job->key, strlen(job->key));
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, keyname, VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    if (key) {
        ValkeyModuleString *value = ValkeyModule_CreateString(ctx, job->value, strlen(job->value));
        ValkeyModule_StringSet(key, value);
        ValkeyModule_FreeString(ctx, value);
        ValkeyModule_CloseKey(key);
        ValkeyModule_Replicate(ctx, "SET", "cc", job->key, job->value);
    }
    ValkeyModule_FreeString(ctx, keyname);
    ValkeyModule_ThreadSafeContextUnlock(ctx);
    ValkeyModule_FreeThreadSafeContext(ctx);
    free(job);
    return NULL;
}

/* GTX.BG key value [ONESHOT]: set a key from a background thread (through the module lock, or through a function
 * queued for the main thread). Replies at once. */
static int Bg_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 3) return ValkeyModule_WrongArity(ctx);
    BgJob *job = calloc(1, sizeof(*job));
    size_t len;
    const char *s = ValkeyModule_StringPtrLen(argv[1], &len);
    snprintf(job->key, sizeof(job->key), "%.*s", (int)len, s);
    s = ValkeyModule_StringPtrLen(argv[2], &len);
    snprintf(job->value, sizeof(job->value), "%.*s", (int)len, s);
    job->oneshot = argc > 3;

    pthread_t tid;
    if (pthread_create(&tid, NULL, Bg_Thread, job) != 0) {
        free(job);
        return ValkeyModule_ReplyWithError(ctx, "ERR cannot start a thread");
    }
    pthread_detach(tid);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* ------------------------------------------------------------------ keyspace notifications */

static void Mirror_Job(ValkeyModuleCtx *ctx, void *pd) {
    char *key = pd;
    char mirrored[300];
    snprintf(mirrored, sizeof(mirrored), "mirrored:%s", key);
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "SET", "cc!", mirrored, "1");
    if (reply) ValkeyModule_FreeCallReply(reply);
}

static int Keyspace_Callback(ValkeyModuleCtx *ctx, int type, const char *event, ValkeyModuleString *key) {
    VALKEYMODULE_NOT_USED(type);
    CheckMainThread();
    size_t len;
    const char *name = ValkeyModule_StringPtrLen(key, &len);

    /* Ignore what this module writes itself */
    if (len >= 9 && memcmp(name, "mirrored:", 9) == 0) return VALKEYMODULE_OK;

    CountEvent(event);
    snprintf(LastEventKey, sizeof(LastEventKey), "%.*s", (int)len, name);

    /* A notification handler may not write; it queues a job that may */
    if (len >= 7 && memcmp(name, "mirror:", 7) == 0 && strcmp(event, "set") == 0) {
        char *copy = malloc(len + 1);
        memcpy(copy, name, len);
        copy[len] = 0;
        ValkeyModule_AddPostNotificationJob(ctx, Mirror_Job, copy, free);
    }
    return VALKEYMODULE_OK;
}

/* GTX.EVENTS [RESET]: the keyspace events seen so far, as name/count pairs, then the last key. */
static int Events_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    if (argc > 1) {
        KeyEventCount = 0;
        LastEventKey[0] = 0;
        return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    }
    ValkeyModule_ReplyWithArray(ctx, KeyEventCount * 2 + 1);
    for (int i = 0; i < KeyEventCount; i++) {
        ValkeyModule_ReplyWithCString(ctx, KeyEvents[i].name);
        ValkeyModule_ReplyWithLongLong(ctx, KeyEvents[i].count);
    }
    ValkeyModule_ReplyWithCString(ctx, LastEventKey);
    return VALKEYMODULE_OK;
}

/* GTX.NOTIFY key: publish a keyspace event of the module's own. */
static int Notify_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_NotifyKeyspaceEvent(ctx, VALKEYMODULE_NOTIFY_MODULE, "gtx.custom", argv[1]);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* ------------------------------------------------------------------ the key API, below the level of commands */

/* Newer than the bundled header: found by name, as a module built against a newer header finds them. */
static int (*HashSetStringRef_Api)(ValkeyModuleKey *key, ValkeyModuleString *field, const char *buf, size_t len) = NULL;
static int (*HashHasStringRef_Api)(ValkeyModuleKey *key, ValkeyModuleString *field) = NULL;
static const char SharedBuffer[] = "shared-value";

static ValkeyModuleKey *OpenSuffixed(ValkeyModuleCtx *ctx, const char *prefix, const char *suffix) {
    ValkeyModuleString *name = ValkeyModule_CreateStringPrintf(ctx, "%s:%s", prefix, suffix);
    return ValkeyModule_OpenKey(ctx, name, VALKEYMODULE_READ | VALKEYMODULE_WRITE);
}

/* GTX.KEYAPI prefix: write through the key API, which raises no keyspace events: set <prefix>:s (with an expiry),
 * push to <prefix>:l, delete <prefix>:d and set a field of <prefix>:h. Replies with the outcomes of the hash string
 * reference calls: [on a missing key, on a missing field, with the bytes the field holds, whether the field then
 * shares the buffer, with other bytes]. */
static int KeyApi_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_AutoMemory(ctx);
    const char *prefix = ValkeyModule_StringPtrLen(argv[1], NULL);
    size_t shared_len = strlen(SharedBuffer);

    ValkeyModuleString *value = ValkeyModule_CreateString(ctx, "string", 6);
    ValkeyModuleKey *key = OpenSuffixed(ctx, prefix, "s");
    ValkeyModule_StringSet(key, value);
    ValkeyModule_SetExpire(key, 600000);
    ValkeyModule_CloseKey(key);

    key = OpenSuffixed(ctx, prefix, "l");
    ValkeyModule_ListPush(key, VALKEYMODULE_LIST_TAIL, value);
    ValkeyModule_CloseKey(key);

    key = OpenSuffixed(ctx, prefix, "d");
    ValkeyModule_DeleteKey(key);
    ValkeyModule_CloseKey(key);

    ValkeyModuleString *field = ValkeyModule_CreateString(ctx, "f", 1);
    ValkeyModuleString *missing = ValkeyModule_CreateString(ctx, "nofield", 7);
    int results[5];

    key = OpenSuffixed(ctx, prefix, "nokey");
    results[0] = HashSetStringRef_Api(key, field, SharedBuffer, shared_len);
    ValkeyModule_CloseKey(key);

    key = OpenSuffixed(ctx, prefix, "h");
    ValkeyModule_HashSet(key, VALKEYMODULE_HASH_NONE, field, ValkeyModule_CreateString(ctx, SharedBuffer, shared_len), NULL);
    results[1] = HashSetStringRef_Api(key, missing, SharedBuffer, shared_len);
    results[2] = HashSetStringRef_Api(key, field, SharedBuffer, shared_len);
    results[3] = HashHasStringRef_Api(key, field);
    results[4] = HashSetStringRef_Api(key, field, "other", 5);
    ValkeyModule_CloseKey(key);

    ValkeyModule_ReplyWithArray(ctx, 5);
    for (int i = 0; i < 5; i++) ValkeyModule_ReplyWithLongLong(ctx, results[i]);
    return VALKEYMODULE_OK;
}

/* ------------------------------------------------------------------ the file descriptor event loop */

static int LoopPipe[2] = {-1, -1};
static long long LoopReadCalls = 0, LoopBytes = 0, LoopWriteCalls = 0;
static char LoopText[128];

/* Reads at most two bytes: a descriptor that stays readable calls back again. */
static void Loop_Readable(int fd, void *user_data, int mask) {
    CheckMainThread();
    if (fd != LoopPipe[0] || user_data != (void *)LoopText || mask != VALKEYMODULE_EVENTLOOP_READABLE) return;
    char buffer[2];
    ssize_t n = read(fd, buffer, sizeof(buffer));
    if (n <= 0) return;
    LoopReadCalls++;
    for (ssize_t i = 0; i < n && LoopBytes < (long long)sizeof(LoopText) - 1; i++) LoopText[LoopBytes++] = buffer[i];
    LoopText[LoopBytes < (long long)sizeof(LoopText) ? LoopBytes : (long long)sizeof(LoopText) - 1] = 0;
}

/* Removes itself: one call, although the descriptor stays writable. */
static void Loop_Writable(int fd, void *user_data, int mask) {
    VALKEYMODULE_NOT_USED(user_data);
    CheckMainThread();
    if (mask != VALKEYMODULE_EVENTLOOP_WRITABLE) return;
    LoopWriteCalls++;
    ValkeyModule_EventLoopDel(fd, VALKEYMODULE_EVENTLOOP_WRITABLE);
}

static void *Loop_Thread(void *arg) {
    char *text = arg;
    ssize_t ignored = write(LoopPipe[1], text, strlen(text));
    (void)ignored;
    free(text);
    return NULL;
}

/* GTX.LOOP START | WRITE text | BG text | WRITABLE | STATE | STOP: a pipe watched through the event loop.
 * STATE replies [read callbacks, bytes read, the text read, writable callbacks]. */
static int Loop_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 2) return ValkeyModule_WrongArity(ctx);
    const char *op = ValkeyModule_StringPtrLen(argv[1], NULL);

    if (strcasecmp(op, "START") == 0) {
        if (LoopPipe[0] != -1) return ValkeyModule_ReplyWithError(ctx, "ERR already started");

        /* What the registration refuses */
        errno = 0;
        if (ValkeyModule_EventLoopAdd(-1, VALKEYMODULE_EVENTLOOP_READABLE, Loop_Readable, NULL) != VALKEYMODULE_ERR || errno != ERANGE)
            return ValkeyModule_ReplyWithError(ctx, "ERR a negative descriptor was accepted");
        errno = 0;
        if (ValkeyModule_EventLoopAdd(0, 0, Loop_Readable, NULL) != VALKEYMODULE_ERR || errno != EINVAL)
            return ValkeyModule_ReplyWithError(ctx, "ERR an empty mask was accepted");
        errno = 0;
        if (ValkeyModule_EventLoopAdd(0, VALKEYMODULE_EVENTLOOP_READABLE, NULL, NULL) != VALKEYMODULE_ERR || errno != EINVAL)
            return ValkeyModule_ReplyWithError(ctx, "ERR a missing callback was accepted");
        errno = 0;
        if (ValkeyModule_EventLoopDel(-1, VALKEYMODULE_EVENTLOOP_READABLE) != VALKEYMODULE_ERR || errno != ERANGE)
            return ValkeyModule_ReplyWithError(ctx, "ERR removing a negative descriptor succeeded");

        if (pipe2(LoopPipe, O_NONBLOCK | O_CLOEXEC) != 0) return ValkeyModule_ReplyWithError(ctx, "ERR pipe");
        LoopReadCalls = LoopBytes = LoopWriteCalls = 0;
        LoopText[0] = 0;
        if (ValkeyModule_EventLoopAdd(LoopPipe[0], VALKEYMODULE_EVENTLOOP_READABLE, Loop_Readable, LoopText) != VALKEYMODULE_OK)
            return ValkeyModule_ReplyWithError(ctx, "ERR cannot watch the pipe");
        return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    }

    if (strcasecmp(op, "STATE") == 0) {
        ValkeyModule_ReplyWithArray(ctx, 4);
        ValkeyModule_ReplyWithLongLong(ctx, LoopReadCalls);
        ValkeyModule_ReplyWithLongLong(ctx, LoopBytes);
        ValkeyModule_ReplyWithCString(ctx, LoopText);
        ValkeyModule_ReplyWithLongLong(ctx, LoopWriteCalls);
        return VALKEYMODULE_OK;
    }

    if (LoopPipe[0] == -1) return ValkeyModule_ReplyWithError(ctx, "ERR not started");

    if (strcasecmp(op, "WRITE") == 0 && argc == 3) {
        size_t len;
        const char *text = ValkeyModule_StringPtrLen(argv[2], &len);
        ssize_t written = write(LoopPipe[1], text, len);
        return ValkeyModule_ReplyWithLongLong(ctx, (long long)written);
    }

    if (strcasecmp(op, "BG") == 0 && argc == 3) {
        pthread_t tid;
        char *text = strdup(ValkeyModule_StringPtrLen(argv[2], NULL));
        if (pthread_create(&tid, NULL, Loop_Thread, text) != 0) {
            free(text);
            return ValkeyModule_ReplyWithError(ctx, "ERR cannot start a thread");
        }
        pthread_detach(tid);
        return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    }

    if (strcasecmp(op, "WRITABLE") == 0) {
        if (ValkeyModule_EventLoopAdd(LoopPipe[1], VALKEYMODULE_EVENTLOOP_WRITABLE, Loop_Writable, NULL) != VALKEYMODULE_OK)
            return ValkeyModule_ReplyWithError(ctx, "ERR cannot watch the pipe");
        return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    }

    if (strcasecmp(op, "STOP") == 0) {
        if (ValkeyModule_EventLoopDel(LoopPipe[0], VALKEYMODULE_EVENTLOOP_READABLE) != VALKEYMODULE_OK)
            return ValkeyModule_ReplyWithError(ctx, "ERR cannot stop watching");
        /* Removing what is not watched is not an error */
        if (ValkeyModule_EventLoopDel(LoopPipe[0], VALKEYMODULE_EVENTLOOP_READABLE | VALKEYMODULE_EVENTLOOP_WRITABLE) != VALKEYMODULE_OK)
            return ValkeyModule_ReplyWithError(ctx, "ERR removing twice failed");
        close(LoopPipe[0]);
        close(LoopPipe[1]);
        LoopPipe[0] = LoopPipe[1] = -1;
        return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    }

    return ValkeyModule_ReplyWithError(ctx, "ERR unknown subcommand");
}

/* ------------------------------------------------------------------ server events */

static void Server_Event(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid, uint64_t subevent, void *data) {
    VALKEYMODULE_NOT_USED(ctx);
    CheckMainThread();
    switch (eid.id) {
    case VALKEYMODULE_EVENT_FLUSHDB:
        if (subevent == VALKEYMODULE_SUBEVENT_FLUSHDB_START) SrvFlushStart++; else SrvFlushEnd++;
        break;
    case VALKEYMODULE_EVENT_PERSISTENCE:
        if (subevent == VALKEYMODULE_SUBEVENT_PERSISTENCE_ENDED) SrvPersistEnd++;
        else if (subevent != VALKEYMODULE_SUBEVENT_PERSISTENCE_FAILED) SrvPersistStart++;
        break;
    case VALKEYMODULE_EVENT_LOADING: SrvLoading++; break;
    case VALKEYMODULE_EVENT_CONFIG: {
        ValkeyModuleConfigChangeV1 *change = data;
        SrvConfig++;
        if (change && change->num_changes > 0) snprintf(LastConfigName, sizeof(LastConfigName), "%s", change->config_names[0]);
        break;
    }
    case VALKEYMODULE_EVENT_MODULE_CHANGE: SrvModule++; break;
    case VALKEYMODULE_EVENT_SWAPDB: SrvSwapDb++; break;
    case VALKEYMODULE_EVENT_CLIENT_CHANGE:
        if (subevent == VALKEYMODULE_SUBEVENT_CLIENT_CHANGE_CONNECTED) SrvClientConnected++; else SrvClientDisconnected++;
        break;
    case VALKEYMODULE_EVENT_CRON_LOOP: SrvCron++; break;
    case VALKEYMODULE_EVENT_SHUTDOWN: SrvShutdown++; break;
    case VALKEYMODULE_EVENT_REPLICATION_ROLE_CHANGED: SrvRole++; break;
    case VALKEYMODULE_EVENT_REPLICA_CHANGE:
        if (subevent == VALKEYMODULE_SUBEVENT_REPLICA_CHANGE_ONLINE) SrvReplicaOnline++; else SrvReplicaOffline++;
        break;
    case VALKEYMODULE_EVENT_PRIMARY_LINK_CHANGE:
        if (subevent == VALKEYMODULE_SUBEVENT_PRIMARY_LINK_UP) SrvLinkUp++; else SrvLinkDown++;
        break;
    }
}

/* GTX.SRVEVENTS: the server event counters, as a flat name/value array. */
static int SrvEvents_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    const char *names[] = {"flush_start", "flush_end", "persist_start", "persist_end", "loading", "config", "module",
                           "swapdb", "client_connected", "client_disconnected", "cron", "role", "off_main_thread",
                           "replica_online", "replica_offline", "link_up", "link_down"};
    long long values[] = {SrvFlushStart, SrvFlushEnd, SrvPersistStart, SrvPersistEnd, SrvLoading, SrvConfig, SrvModule,
                          SrvSwapDb, SrvClientConnected, SrvClientDisconnected, SrvCron, SrvRole, OffMainThreadCalls,
                          SrvReplicaOnline, SrvReplicaOffline, SrvLinkUp, SrvLinkDown};
    int n = (int)(sizeof(values) / sizeof(values[0]));
    ValkeyModule_ReplyWithArray(ctx, n * 2 + 1);
    for (int i = 0; i < n; i++) {
        ValkeyModule_ReplyWithCString(ctx, names[i]);
        ValkeyModule_ReplyWithLongLong(ctx, values[i]);
    }
    ValkeyModule_ReplyWithCString(ctx, LastConfigName);
    return VALKEYMODULE_OK;
}

/* ------------------------------------------------------------------ scans */

typedef struct ScanStats {
    long long keys;
    long long strings;
    long long string_bytes;
    long long hashes;
} ScanStats;

static void Scan_Callback(ValkeyModuleCtx *ctx, ValkeyModuleString *keyname, ValkeyModuleKey *key, void *privdata) {
    VALKEYMODULE_NOT_USED(ctx);
    VALKEYMODULE_NOT_USED(keyname);
    ScanStats *stats = privdata;
    stats->keys++;
    if (key == NULL) return;
    int type = ValkeyModule_KeyType(key);
    if (type == VALKEYMODULE_KEYTYPE_STRING) {
        stats->strings++;
        stats->string_bytes += (long long)ValkeyModule_ValueLength(key);
    } else if (type == VALKEYMODULE_KEYTYPE_HASH) {
        stats->hashes++;
    }
}

/* GTX.SCAN: scan the whole keyspace; replies [keys, strings, string bytes, hashes, dbsize]. */
static int Scan_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ScanStats stats = {0};
    ValkeyModuleScanCursor *cursor = ValkeyModule_ScanCursorCreate();
    while (ValkeyModule_Scan(ctx, cursor, Scan_Callback, &stats)) {
    }
    ValkeyModule_ScanCursorDestroy(cursor);

    ValkeyModule_ReplyWithArray(ctx, 5);
    ValkeyModule_ReplyWithLongLong(ctx, stats.keys);
    ValkeyModule_ReplyWithLongLong(ctx, stats.strings);
    ValkeyModule_ReplyWithLongLong(ctx, stats.string_bytes);
    ValkeyModule_ReplyWithLongLong(ctx, stats.hashes);
    ValkeyModule_ReplyWithLongLong(ctx, (long long)ValkeyModule_DbSize(ctx));
    return VALKEYMODULE_OK;
}

typedef struct ScanKeyOut {
    ValkeyModuleCtx *ctx;
    long long count;
} ScanKeyOut;

static void ScanKey_Callback(ValkeyModuleKey *key, ValkeyModuleString *field, ValkeyModuleString *value, void *privdata) {
    VALKEYMODULE_NOT_USED(key);
    ScanKeyOut *out = privdata;
    ValkeyModule_ReplyWithString(out->ctx, field);
    if (value) ValkeyModule_ReplyWithString(out->ctx, value); else ValkeyModule_ReplyWithNull(out->ctx);
    out->count += 2;
}

/* GTX.SCANKEY key: the elements of a hash, set or sorted set, as field/value pairs. */
static int ScanKey_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ);
    if (key == NULL) return ValkeyModule_ReplyWithEmptyArray(ctx);

    ScanKeyOut out = {ctx, 0};
    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_LEN);
    ValkeyModuleScanCursor *cursor = ValkeyModule_ScanCursorCreate();
    while (ValkeyModule_ScanKey(key, cursor, ScanKey_Callback, &out)) {
    }
    ValkeyModule_ScanCursorDestroy(cursor);
    ValkeyModule_ReplySetArrayLength(ctx, out.count);
    ValkeyModule_CloseKey(key);
    return VALKEYMODULE_OK;
}

/* GTX.RANDOMKEY: a random key, or null when the database is empty. */
static int RandomKey_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModuleString *key = ValkeyModule_RandomKey(ctx);
    if (key == NULL) return ValkeyModule_ReplyWithNull(ctx);
    ValkeyModule_ReplyWithString(ctx, key);
    ValkeyModule_FreeString(ctx, key);
    return VALKEYMODULE_OK;
}

/* ------------------------------------------------------------------ configuration parameters */

static int CfgFlag_Get(const char *name, void *privdata) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    return CfgFlag;
}
static int CfgFlag_Set(const char *name, int value, void *privdata, ValkeyModuleString **err) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    VALKEYMODULE_NOT_USED(err);
    CfgFlag = value;
    return VALKEYMODULE_OK;
}
static long long CfgLimit_Get(const char *name, void *privdata) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    return CfgLimit;
}
static int CfgLimit_Set(const char *name, long long value, void *privdata, ValkeyModuleString **err) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    if (value == 13) {
        *err = ValkeyModule_CreateString(NULL, "thirteen is refused", 19);
        return VALKEYMODULE_ERR;
    }
    CfgLimit = value;
    return VALKEYMODULE_OK;
}
static ValkeyModuleString *CfgName_Get(const char *name, void *privdata) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    return CfgName;
}
static int CfgName_Set(const char *name, ValkeyModuleString *value, void *privdata, ValkeyModuleString **err) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    VALKEYMODULE_NOT_USED(err);
    if (CfgName) ValkeyModule_FreeString(NULL, CfgName);
    CfgName = value;
    if (CfgName) ValkeyModule_RetainString(NULL, CfgName);
    return VALKEYMODULE_OK;
}
static int CfgMode_Get(const char *name, void *privdata) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    return CfgMode;
}
static int CfgMode_Set(const char *name, int value, void *privdata, ValkeyModuleString **err) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    VALKEYMODULE_NOT_USED(err);
    CfgMode = value;
    return VALKEYMODULE_OK;
}
static int Cfg_Apply(ValkeyModuleCtx *ctx, void *privdata, ValkeyModuleString **err) {
    VALKEYMODULE_NOT_USED(ctx);
    VALKEYMODULE_NOT_USED(privdata);
    VALKEYMODULE_NOT_USED(err);
    CfgApplied++;
    return VALKEYMODULE_OK;
}

/* GTX.CONFIG: [flag, limit, name, mode, applied]. */
static int Config_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModule_ReplyWithArray(ctx, 5);
    ValkeyModule_ReplyWithLongLong(ctx, CfgFlag);
    ValkeyModule_ReplyWithLongLong(ctx, CfgLimit);
    if (CfgName) ValkeyModule_ReplyWithString(ctx, CfgName); else ValkeyModule_ReplyWithNull(ctx);
    ValkeyModule_ReplyWithLongLong(ctx, CfgMode);
    ValkeyModule_ReplyWithLongLong(ctx, CfgApplied);
    return VALKEYMODULE_OK;
}

/* ------------------------------------------------------------------ INFO and server information */

static void Info_Callback(ValkeyModuleInfoCtx *ctx, int for_crash_report) {
    VALKEYMODULE_NOT_USED(for_crash_report);
    if (ValkeyModule_InfoAddSection(ctx, "stats") == VALKEYMODULE_OK) {
        ValkeyModule_InfoAddFieldLongLong(ctx, "filter_calls", FilterCalls);
        ValkeyModule_InfoAddFieldCString(ctx, "greeting", "hello");
        ValkeyModule_InfoAddFieldDouble(ctx, "ratio", 0.5);
        ValkeyModule_InfoBeginDictField(ctx, "limits");
        ValkeyModule_InfoAddFieldLongLong(ctx, "limit", CfgLimit);
        ValkeyModule_InfoAddFieldLongLong(ctx, "flag", CfgFlag);
        ValkeyModule_InfoEndDictField(ctx);
    }
    if (ValkeyModule_InfoAddSection(ctx, "extra") == VALKEYMODULE_OK) {
        ValkeyModule_InfoAddFieldULongLong(ctx, "unloads", (unsigned long long)UnloadCalls);
    }
}

/* GTX.SERVERINFO field [section]: a field of the server's INFO, or null. */
static int ServerInfo_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 2) return ValkeyModule_WrongArity(ctx);
    const char *section = argc > 2 ? ValkeyModule_StringPtrLen(argv[2], NULL) : NULL;
    ValkeyModuleServerInfoData *info = ValkeyModule_GetServerInfo(ctx, section);
    if (info == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR no server info");
    const char *value = ValkeyModule_ServerInfoGetFieldC(info, ValkeyModule_StringPtrLen(argv[1], NULL));
    if (value) ValkeyModule_ReplyWithCString(ctx, value); else ValkeyModule_ReplyWithNull(ctx);
    ValkeyModule_FreeServerInfo(ctx, info);
    return VALKEYMODULE_OK;
}

/* ------------------------------------------------------------------ command metadata */

/* GTX.KS key1 key2: both keys are declared through key specifications; replies with the context flags. */
static int KeySpecs_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *a = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    ValkeyModuleKey *b = ValkeyModule_OpenKey(ctx, argv[2], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    if (a) ValkeyModule_StringSet(a, argv[2]);
    if (b) ValkeyModule_StringSet(b, argv[1]);
    if (a) ValkeyModule_CloseKey(a);
    if (b) ValkeyModule_CloseKey(b);
    ValkeyModule_ReplicateVerbatim(ctx);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* GTX.FLAGS: the context flags, as names. */
static int Flags_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    int flags = ValkeyModule_GetContextFlags(ctx);
    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_LEN);
    long n = 0;
    if (flags & VALKEYMODULE_CTX_FLAGS_MULTI) { ValkeyModule_ReplyWithCString(ctx, "multi"); n++; }
    if (flags & VALKEYMODULE_CTX_FLAGS_LUA) { ValkeyModule_ReplyWithCString(ctx, "lua"); n++; }
    if (flags & VALKEYMODULE_CTX_FLAGS_PRIMARY) { ValkeyModule_ReplyWithCString(ctx, "primary"); n++; }
    if (flags & VALKEYMODULE_CTX_FLAGS_REPLICA) { ValkeyModule_ReplyWithCString(ctx, "replica"); n++; }
    if (flags & VALKEYMODULE_CTX_FLAGS_CLUSTER) { ValkeyModule_ReplyWithCString(ctx, "cluster"); n++; }
    if (flags & VALKEYMODULE_CTX_FLAGS_DENY_BLOCKING) { ValkeyModule_ReplyWithCString(ctx, "deny-blocking"); n++; }
    if (flags & VALKEYMODULE_CTX_FLAGS_RESP3) { ValkeyModule_ReplyWithCString(ctx, "resp3"); n++; }
    ValkeyModule_ReplySetArrayLength(ctx, n);
    return VALKEYMODULE_OK;
}

/* GTX.REPL key value [key value ...]: propagate one SET per pair; with several pairs they form one unit. */
static int Repl_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 3 || (argc - 1) % 2 != 0) return ValkeyModule_WrongArity(ctx);
    for (int i = 1; i + 1 < argc; i += 2) {
        ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[i], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
        if (key == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR cannot open key");
        ValkeyModule_StringSet(key, argv[i + 1]);
        ValkeyModule_CloseKey(key);
        ValkeyModule_Replicate(ctx, "SET", "ss", argv[i], argv[i + 1]);
    }
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* ------------------------------------------------------------------ users, ACL checks, clients */

/* GTX.ACL.CHECK user command [arg ...]: whether the ACL user may run the command: "allowed", "denied" or "nouser". */
static int AclCheck_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleUser *user = ValkeyModule_GetModuleUserFromUserName(argv[1]);
    if (user == NULL) return ValkeyModule_ReplyWithSimpleString(ctx, "nouser");
    int allowed = ValkeyModule_ACLCheckCommandPermissions(user, &argv[2], argc - 2) == VALKEYMODULE_OK;
    int key_ok = ValkeyModule_ACLCheckKeyPermissions(user, argv[1], VALKEYMODULE_CMD_KEY_ACCESS) == VALKEYMODULE_OK;
    ValkeyModule_FreeModuleUser(user);
    if (!key_ok) return ValkeyModule_ReplyWithError(ctx, "ERR key check failed");
    return ValkeyModule_ReplyWithSimpleString(ctx, allowed ? "allowed" : "denied");
}

/* GTX.ACL.MODUSER: a user private to the module, allowed GET and denied SET; replies [get, set, acl string]. */
static int AclModuleUser_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModuleUser *user = ValkeyModule_CreateModuleUser("gtx-private");
    ValkeyModuleString *error = NULL;
    if (ValkeyModule_SetModuleUserACLString(ctx, user, "on +get -set", &error) != VALKEYMODULE_OK) {
        ValkeyModule_ReplyWithError(ctx, "ERR acl string refused");
        ValkeyModule_FreeModuleUser(user);
        return VALKEYMODULE_OK;
    }
    int bad = ValkeyModule_SetModuleUserACL(user, "+nosuchcommand") == VALKEYMODULE_OK;

    ValkeyModuleString *get = ValkeyModule_CreateString(ctx, "GET", 3);
    ValkeyModuleString *set = ValkeyModule_CreateString(ctx, "SET", 3);
    int can_get = ValkeyModule_ACLCheckCommandPermissions(user, &get, 1) == VALKEYMODULE_OK;
    int can_set = ValkeyModule_ACLCheckCommandPermissions(user, &set, 1) == VALKEYMODULE_OK;
    ValkeyModuleString *acl = ValkeyModule_GetModuleUserACLString(user);

    ValkeyModule_ReplyWithArray(ctx, 4);
    ValkeyModule_ReplyWithLongLong(ctx, can_get);
    ValkeyModule_ReplyWithLongLong(ctx, can_set);
    ValkeyModule_ReplyWithLongLong(ctx, bad);
    ValkeyModule_ReplyWithString(ctx, acl);

    ValkeyModule_FreeString(ctx, acl);
    ValkeyModule_FreeString(ctx, get);
    ValkeyModule_FreeString(ctx, set);
    ValkeyModule_FreeModuleUser(user);
    return VALKEYMODULE_OK;
}

/* GTX.CLIENT: [client id, user name, client name, address non-empty, db]. */
static int Client_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    unsigned long long id = ValkeyModule_GetClientId(ctx);
    ValkeyModuleClientInfo info = VALKEYMODULE_CLIENTINFO_INITIALIZER_V1;
    int found = ValkeyModule_GetClientInfoById(&info, id) == VALKEYMODULE_OK;
    ValkeyModuleString *user = ValkeyModule_GetCurrentUserName(ctx);
    ValkeyModuleString *name = ValkeyModule_GetClientNameById(ctx, id);

    ValkeyModule_ReplyWithArray(ctx, 6);
    ValkeyModule_ReplyWithLongLong(ctx, (long long)id);
    ValkeyModule_ReplyWithString(ctx, user);
    if (name) ValkeyModule_ReplyWithString(ctx, name); else ValkeyModule_ReplyWithNull(ctx);
    ValkeyModule_ReplyWithLongLong(ctx, found && info.id == id && info.addr[0] != 0 && info.port != 0);
    ValkeyModule_ReplyWithLongLong(ctx, found ? info.db : -1);
    ValkeyModule_ReplyWithLongLong(ctx, ValkeyModule_GetClientInfoById(NULL, id + 1000000) == VALKEYMODULE_OK);

    ValkeyModule_FreeString(ctx, user);
    if (name) ValkeyModule_FreeString(ctx, name);
    return VALKEYMODULE_OK;
}

static void User_Changed(uint64_t client_id, void *privdata) {
    VALKEYMODULE_NOT_USED(client_id);
    VALKEYMODULE_NOT_USED(privdata);
    UserChanged++;
}

/* Authentication that is decided off the main thread: the thread hands its verdict back as the private data of the
 * blocked client ("gtxslow"), or gives up on the client ("gtxabort"). */
typedef struct AuthJob {
    ValkeyModuleBlockedClient *bc;
    int abort;
    char password[64];
} AuthJob;

static long long AuthVerdictsFreed = 0;

static void *Auth_Thread(void *arg) {
    AuthJob *job = arg;
    if (job->abort)
        ValkeyModule_AbortBlock(job->bc);
    else
        ValkeyModule_UnblockClient(job->bc, strdup(strcmp(job->password, "slowpass") == 0 ? "allow" : "deny"));
    free(job);
    return NULL;
}

static void Auth_FreeVerdict(ValkeyModuleCtx *ctx, void *privdata) {
    VALKEYMODULE_NOT_USED(ctx);
    CheckMainThread();
    AuthVerdictsFreed++;
    free(privdata);
}

static int Auth_Reply(ValkeyModuleCtx *ctx, ValkeyModuleString *username, ValkeyModuleString *password, ValkeyModuleString **err) {
    VALKEYMODULE_NOT_USED(username);
    VALKEYMODULE_NOT_USED(password);
    CheckMainThread();
    const char *verdict = ValkeyModule_GetBlockedClientPrivateData(ctx);
    if (ValkeyModule_IsBlockedReplyRequest(ctx) && verdict != NULL && strcmp(verdict, "allow") == 0 &&
        ValkeyModule_AuthenticateClientWithACLUser(ctx, "default", 7, NULL, NULL, NULL) == VALKEYMODULE_OK)
        return VALKEYMODULE_AUTH_HANDLED;
    *err = ValkeyModule_CreateString(ctx, "denied by gtx, later", 20);
    return VALKEYMODULE_AUTH_HANDLED;
}

/* Authentication: user "gtxuser" is the module's. With password "letmein" the client becomes the ACL user
 * "default"; with any other password the attempt is denied. "gtxslow" (password "slowpass") and "gtxabort" are
 * decided by a thread while the client waits. Other users are left to the server. */
static int Auth_Callback(ValkeyModuleCtx *ctx, ValkeyModuleString *username, ValkeyModuleString *password, ValkeyModuleString **err) {
    CheckMainThread();
    size_t ulen, plen;
    const char *user = ValkeyModule_StringPtrLen(username, &ulen);
    const char *pass = ValkeyModule_StringPtrLen(password, &plen);

    int slow = ulen == 7 && memcmp(user, "gtxslow", 7) == 0;
    int abort = ulen == 8 && memcmp(user, "gtxabort", 8) == 0;
    if (slow || abort) {
        ValkeyModuleBlockedClient *bc = ValkeyModule_BlockClientOnAuth(ctx, Auth_Reply, Auth_FreeVerdict);
        pthread_t tid;
        AuthJob *job = calloc(1, sizeof(*job));
        job->bc = bc;
        job->abort = abort;
        snprintf(job->password, sizeof(job->password), "%.*s", (int)plen, pass);
        if (bc == NULL || pthread_create(&tid, NULL, Auth_Thread, job) != 0) {
            free(job);
            if (bc) ValkeyModule_AbortBlock(bc);
            *err = ValkeyModule_CreateString(ctx, "cannot block", 12);
            return VALKEYMODULE_AUTH_HANDLED;
        }
        pthread_detach(tid);
        return VALKEYMODULE_AUTH_HANDLED;
    }

    if (ulen != 7 || memcmp(user, "gtxuser", 7) != 0) return VALKEYMODULE_AUTH_NOT_HANDLED;

    if (plen == 7 && memcmp(pass, "letmein", 7) == 0) {
        if (ValkeyModule_AuthenticateClientWithACLUser(ctx, "default", 7, User_Changed, NULL, NULL) == VALKEYMODULE_OK)
            return VALKEYMODULE_AUTH_HANDLED;
    }
    *err = ValkeyModule_CreateString(ctx, "denied by gtx", 13);
    return VALKEYMODULE_AUTH_HANDLED;
}

/* ------------------------------------------------------------------ command filter */

/* Rewrites "GTX.REWRITEME x" into "GTX.ECHO rewritten x", and drops the last argument of "GTX.ECHO ... DROPME". */
static void Command_Filter(ValkeyModuleCommandFilterCtx *filter) {
    CheckMainThread();
    FilterCalls++;
    int argc = ValkeyModule_CommandFilterArgsCount(filter);
    if (argc < 1) return;
    size_t len;
    const char *name = ValkeyModule_StringPtrLen(ValkeyModule_CommandFilterArgGet(filter, 0), &len);
    if (len == 13 && strncasecmp(name, "GTX.REWRITEME", 13) == 0) {
        ValkeyModule_CommandFilterArgReplace(filter, 0, ValkeyModule_CreateString(NULL, "GTX.ECHO", 8));
        ValkeyModule_CommandFilterArgInsert(filter, 1, ValkeyModule_CreateString(NULL, "rewritten", 9));
    } else if (len == 8 && strncasecmp(name, "GTX.ECHO", 8) == 0 && argc > 2) {
        const char *last = ValkeyModule_StringPtrLen(ValkeyModule_CommandFilterArgGet(filter, argc - 1), &len);
        if (len == 6 && memcmp(last, "DROPME", 6) == 0) ValkeyModule_CommandFilterArgDelete(filter, argc - 1);
    }
}

/* GTX.FILTER ON|OFF|COUNT */
static int Filter_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    const char *op = ValkeyModule_StringPtrLen(argv[1], NULL);
    if (strcasecmp(op, "ON") == 0) {
        if (Filter == NULL) Filter = ValkeyModule_RegisterCommandFilter(ctx, Command_Filter, 0);
        return Filter ? ValkeyModule_ReplyWithSimpleString(ctx, "OK") : ValkeyModule_ReplyWithError(ctx, "ERR filter not registered");
    }
    if (strcasecmp(op, "OFF") == 0) {
        if (Filter) {
            ValkeyModule_UnregisterCommandFilter(ctx, Filter);
            Filter = NULL;
        }
        return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    }
    return ValkeyModule_ReplyWithLongLong(ctx, FilterCalls);
}

/* GTX.ECHO arg ...: the arguments, as an array. */
static int Echo_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    ValkeyModule_ReplyWithArray(ctx, argc - 1);
    for (int i = 1; i < argc; i++) ValkeyModule_ReplyWithString(ctx, argv[i]);
    return VALKEYMODULE_OK;
}

/* ------------------------------------------------------------------ cluster */

static void Cluster_Receiver(ValkeyModuleCtx *ctx, const char *sender_id, uint8_t type, const unsigned char *payload, uint32_t len) {
    VALKEYMODULE_NOT_USED(ctx);
    CheckMainThread();
    ClusterReceived++;
    memcpy(ClusterLastSender, sender_id, 40);
    ClusterLastSender[40] = 0;
    snprintf(ClusterLastMessage, sizeof(ClusterLastMessage), "%u:%.*s", (unsigned)type, (int)len, (const char *)payload);
}

/* GTX.CLUSTER INFO | SEND target|* type message | LAST */
static int Cluster_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 2) return ValkeyModule_WrongArity(ctx);
    const char *op = ValkeyModule_StringPtrLen(argv[1], NULL);

    if (strcasecmp(op, "INFO") == 0) {
        size_t count = 0;
        char **ids = ValkeyModule_GetClusterNodesList(ctx, &count);
        const char *me = ValkeyModule_GetMyClusterID();

        /* The address is written as a string: the bytes after its terminator are the caller's, and modules pass
         * buffers shorter than the longest address there is. */
        for (size_t i = 0; i < count; i++) {
            struct {
                char ip[16];
                unsigned char guard[48];
            } address;
            memset(&address, 0x5A, sizeof(address));
            if (ValkeyModule_GetClusterNodeInfo(ctx, ids[i], address.ip, NULL, NULL, NULL) != VALKEYMODULE_OK) continue;
            size_t length = strnlen(address.ip, sizeof(address));
            for (size_t b = length + 1; b < sizeof(address); b++) {
                if (((unsigned char *)&address)[b] != 0x5A) {
                    ValkeyModule_FreeClusterNodesList(ids);
                    return ValkeyModule_ReplyWithError(ctx, "ERR GetClusterNodeInfo wrote past the end of the address");
                }
            }
        }
        ValkeyModule_ReplyWithArray(ctx, 3 + (long)count * 4);
        ValkeyModule_ReplyWithLongLong(ctx, (long long)ValkeyModule_GetClusterSize());
        if (me) ValkeyModule_ReplyWithCString(ctx, me); else ValkeyModule_ReplyWithNull(ctx);
        ValkeyModule_ReplyWithLongLong(ctx, (long long)count);
        for (size_t i = 0; i < count; i++) {
            char ip[64] = {0};
            char primary[41] = {0};
            int port = 0, flags = 0;
            ValkeyModule_GetClusterNodeInfo(ctx, ids[i], ip, primary, &port, &flags);
            ValkeyModule_ReplyWithStringBuffer(ctx, ids[i], 40);
            ValkeyModule_ReplyWithLongLong(ctx, port);
            ValkeyModule_ReplyWithLongLong(ctx, flags);
            ValkeyModule_ReplyWithCString(ctx, primary);
        }
        if (ids) ValkeyModule_FreeClusterNodesList(ids);
        return VALKEYMODULE_OK;
    }

    if (strcasecmp(op, "SEND") == 0 && argc == 5) {
        size_t tlen, mlen;
        const char *target = ValkeyModule_StringPtrLen(argv[2], &tlen);
        long long type;
        if (ValkeyModule_StringToLongLong(argv[3], &type) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR invalid type");
        const char *message = ValkeyModule_StringPtrLen(argv[4], &mlen);
        int result = ValkeyModule_SendClusterMessage(ctx, tlen == 1 && target[0] == '*' ? NULL : target, (uint8_t)type, message, (uint32_t)mlen);
        return ValkeyModule_ReplyWithLongLong(ctx, result == VALKEYMODULE_OK);
    }

    if (strcasecmp(op, "LAST") == 0) {
        ValkeyModule_ReplyWithArray(ctx, 3);
        ValkeyModule_ReplyWithLongLong(ctx, ClusterReceived);
        ValkeyModule_ReplyWithCString(ctx, ClusterLastSender);
        ValkeyModule_ReplyWithCString(ctx, ClusterLastMessage);
        return VALKEYMODULE_OK;
    }

    if (strcasecmp(op, "SLOT") == 0 && argc == 3) {
        unsigned int slot = ValkeyModule_ClusterKeySlot(argv[2]);
        const char *canonical = ValkeyModule_ClusterCanonicalKeyNameInSlot(slot);
        ValkeyModuleString *check = ValkeyModule_CreateString(ctx, canonical, strlen(canonical));
        ValkeyModule_ReplyWithArray(ctx, 2);
        ValkeyModule_ReplyWithLongLong(ctx, slot);
        ValkeyModule_ReplyWithLongLong(ctx, ValkeyModule_ClusterKeySlot(check) == slot);
        ValkeyModule_FreeString(ctx, check);
        return VALKEYMODULE_OK;
    }

    return ValkeyModule_ReplyWithError(ctx, "ERR unknown subcommand");
}

/* ------------------------------------------------------------------ keys a command did not declare */

static char LateTimerKey[300];
static char LateTimerResult[400];

/* Outside any command: read a key through the key API, then through a command. */
static void Late_Timer(ValkeyModuleCtx *ctx, void *data) {
    VALKEYMODULE_NOT_USED(data);
    CheckMainThread();
    ValkeyModuleString *name = ValkeyModule_CreateString(ctx, LateTimerKey, strlen(LateTimerKey));
    char value[200] = "(nil)";
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, name, VALKEYMODULE_READ);
    if (key != NULL) {
        size_t len;
        const char *bytes = ValkeyModule_StringDMA(key, &len, VALKEYMODULE_READ);
        snprintf(value, sizeof(value), "%.*s", (int)len, bytes ? bytes : "");
        ValkeyModule_CloseKey(key);
    }

    errno = 0;
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "GET", "s", name);
    if (reply == NULL) {
        snprintf(LateTimerResult, sizeof(LateTimerResult), "%s|errno %d", value, errno);
    } else {
        snprintf(LateTimerResult, sizeof(LateTimerResult), "%s|called", value);
        ValkeyModule_FreeCallReply(reply);
    }
    ValkeyModule_FreeString(ctx, name);
}

/* GTX.LATE READ key ... | CALL key ... | CALLE key ... | CONFIG name | TIMER key | LAST
 * GTX.LATEW CALLSET key value
 * Neither command declares keys, so the server has checked none of them when it runs. READ uses the key API;
 * CALL runs GET (one key) or EXISTS (several) and CALLSET runs SET, through ValkeyModule_Call, and report the
 * errno of a call that failed (CALLE asks for the error as a reply instead). TIMER does a READ and a CALL of one
 * key from a timer, outside any command; LAST replies with what it found. */
static int Late_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 2) return ValkeyModule_WrongArity(ctx);
    const char *op = ValkeyModule_StringPtrLen(argv[1], NULL);

    if (strcasecmp(op, "READ") == 0 && argc >= 3) {
        ValkeyModule_ReplyWithArray(ctx, argc - 2);
        for (int i = 2; i < argc; i++) {
            ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[i], VALKEYMODULE_READ);
            if (key == NULL) {
                ValkeyModule_ReplyWithNull(ctx);
                continue;
            }
            size_t len;
            const char *bytes = ValkeyModule_StringDMA(key, &len, VALKEYMODULE_READ);
            ValkeyModule_ReplyWithStringBuffer(ctx, bytes ? bytes : "", bytes ? len : 0);
            ValkeyModule_CloseKey(key);
        }
        return VALKEYMODULE_OK;
    }

    int as_reply = strcasecmp(op, "CALLE") == 0;
    if ((as_reply || strcasecmp(op, "CALL") == 0 || strcasecmp(op, "CALLSET") == 0 || strcasecmp(op, "CONFIG") == 0) && argc >= 3) {
        errno = 0;
        ValkeyModuleCallReply *reply;
        if (strcasecmp(op, "CONFIG") == 0)
            reply = ValkeyModule_Call(ctx, "CONFIG", "cs", "GET", argv[2]);
        else if (strcasecmp(op, "CALLSET") == 0)
            reply = argc == 4 ? ValkeyModule_Call(ctx, "SET", "ss!", argv[2], argv[3]) : NULL;
        else if (argc == 3)
            reply = ValkeyModule_Call(ctx, "GET", as_reply ? "sE" : "s", argv[2]);
        else
            reply = ValkeyModule_Call(ctx, "EXISTS", as_reply ? "vE" : "v", argv + 2, (size_t)(argc - 2));

        if (reply == NULL) {
            char message[64];
            snprintf(message, sizeof(message), "ERR call failed with errno %d", errno);
            return ValkeyModule_ReplyWithError(ctx, message);
        }
        ValkeyModule_ReplyWithCallReply(ctx, reply);
        ValkeyModule_FreeCallReply(reply);
        return VALKEYMODULE_OK;
    }

    if (strcasecmp(op, "TIMER") == 0 && argc == 3) {
        size_t len;
        const char *name = ValkeyModule_StringPtrLen(argv[2], &len);
        snprintf(LateTimerKey, sizeof(LateTimerKey), "%.*s", (int)len, name);
        LateTimerResult[0] = 0;
        ValkeyModule_CreateTimer(ctx, 1, Late_Timer, NULL);
        return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    }

    if (strcasecmp(op, "LAST") == 0) return ValkeyModule_ReplyWithCString(ctx, LateTimerResult);

    return ValkeyModule_ReplyWithError(ctx, "ERR unknown subcommand");
}

/* GTX.STATE: [unloads, user changed, off main thread calls, clients blocked on keys so far, authentication
 * verdicts freed]. */
static int State_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    CheckMainThread();
    ValkeyModule_ReplyWithArray(ctx, 5);
    ValkeyModule_ReplyWithLongLong(ctx, UnloadCalls);
    ValkeyModule_ReplyWithLongLong(ctx, UserChanged);
    ValkeyModule_ReplyWithLongLong(ctx, OffMainThreadCalls);
    ValkeyModule_ReplyWithLongLong(ctx, BlockedOnKeys);
    ValkeyModule_ReplyWithLongLong(ctx, AuthVerdictsFreed);
    return VALKEYMODULE_OK;
}

/* ------------------------------------------------------------------ load and unload */

#define CREATE(name, func, flags, first, last, step) \
    if (ValkeyModule_CreateCommand(ctx, name, func, flags, first, last, step) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (ValkeyModule_Init(ctx, "gtx", 7, VALKEYMODULE_APIVER_1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;

    MainThread = pthread_self();
    int subscribe_clients = 0, fail_load = 0;
    for (int i = 0; i < argc; i++) {
        const char *arg = ValkeyModule_StringPtrLen(argv[i], NULL);
        if (strcasecmp(arg, "CLIENTS") == 0) subscribe_clients = 1;
        if (strcasecmp(arg, "FAIL") == 0) fail_load = 1;
    }

    CREATE("gtx.block", Block_Command, "write", 1, 1, 1);
    CREATE("gtx.blpop", BlockKeys_Command, "write", 1, 1, 1);
    CREATE("gtx.signal", Signal_Command, "write", 1, 1, 1);
    CREATE("gtx.bg", Bg_Command, "write", 0, 0, 0);
    CREATE("gtx.events", Events_Command, "readonly", 0, 0, 0);
    CREATE("gtx.notify", Notify_Command, "write", 1, 1, 1);
    CREATE("gtx.srvevents", SrvEvents_Command, "readonly", 0, 0, 0);
    CREATE("gtx.scan", Scan_Command, "readonly", 0, 0, 0);
    CREATE("gtx.scankey", ScanKey_Command, "readonly", 1, 1, 1);
    CREATE("gtx.randomkey", RandomKey_Command, "readonly", 0, 0, 0);
    CREATE("gtx.config", Config_Command, "readonly", 0, 0, 0);
    CREATE("gtx.serverinfo", ServerInfo_Command, "readonly", 0, 0, 0);
    CREATE("gtx.ks", KeySpecs_Command, "write", 0, 0, 0);
    CREATE("gtx.flags", Flags_Command, "readonly", 0, 0, 0);
    CREATE("gtx.repl", Repl_Command, "write", 0, 0, 0);
    CREATE("gtx.acl.check", AclCheck_Command, "readonly", 0, 0, 0);
    CREATE("gtx.acl.moduser", AclModuleUser_Command, "readonly", 0, 0, 0);
    CREATE("gtx.client", Client_Command, "readonly", 0, 0, 0);
    CREATE("gtx.filter", Filter_Command, "write", 0, 0, 0);
    CREATE("gtx.echo", Echo_Command, "readonly", 0, 0, 0);
    CREATE("gtx.cluster", Cluster_Command, "readonly", 0, 0, 0);
    CREATE("gtx.state", State_Command, "readonly", 0, 0, 0);
    CREATE("gtx.keyapi", KeyApi_Command, "write", 0, 0, 0);
    CREATE("gtx.loop", Loop_Command, "readonly", 0, 0, 0);
    CREATE("gtx.late", Late_Command, "readonly", 0, 0, 0);
    CREATE("gtx.latew", Late_Command, "write", 0, 0, 0);

    ValkeyModule_GetApi("ValkeyModule_HashSetStringRef", (void *)&HashSetStringRef_Api);
    ValkeyModule_GetApi("ValkeyModule_HashHasStringRef", (void *)&HashHasStringRef_Api);
    if (HashSetStringRef_Api == NULL || HashHasStringRef_Api == NULL) return VALKEYMODULE_ERR;

    /* GTX.KS declares its two keys, its arity and its documentation through command info */
    ValkeyModuleCommand *ks = ValkeyModule_GetCommand(ctx, "gtx.ks");
    ValkeyModuleCommandKeySpec specs[] = {
        {.notes = "both keys",
         .flags = VALKEYMODULE_CMD_KEY_RW | VALKEYMODULE_CMD_KEY_UPDATE,
         .begin_search_type = VALKEYMODULE_KSPEC_BS_INDEX,
         .bs.index.pos = 1,
         .find_keys_type = VALKEYMODULE_KSPEC_FK_RANGE,
         .fk.range = {.lastkey = 1, .keystep = 1, .limit = 0}},
        {0}};
    ValkeyModuleCommandInfo info = {
        .version = VALKEYMODULE_COMMAND_INFO_VERSION,
        .summary = "Swaps two values",
        .complexity = "O(1)",
        .since = "1.0.0",
        .arity = 3,
        .key_specs = specs,
    };
    if (ks == NULL || ValkeyModule_SetCommandInfo(ks, &info) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_SetCommandInfo(ks, &info) == VALKEYMODULE_OK) return VALKEYMODULE_ERR; /* only once */
    if (ValkeyModule_AddACLCategory(ctx, "gtxcat") != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_SetCommandACLCategories(ks, "write gtxcat") != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_SetCommandACLCategories(ks, "nosuchcategory") == VALKEYMODULE_OK) return VALKEYMODULE_ERR;

    /* Configuration parameters */
    const char *mode_names[] = {"slow", "fast", "turbo"};
    const int mode_values[] = {0, 1, 2};
    if (ValkeyModule_RegisterBoolConfig(ctx, "flag", 0, VALKEYMODULE_CONFIG_DEFAULT, CfgFlag_Get, CfgFlag_Set, Cfg_Apply, NULL) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_RegisterNumericConfig(ctx, "limit", 10, VALKEYMODULE_CONFIG_DEFAULT, 1, 1000, CfgLimit_Get, CfgLimit_Set, Cfg_Apply, NULL) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_RegisterStringConfig(ctx, "name", "anon", VALKEYMODULE_CONFIG_DEFAULT, CfgName_Get, CfgName_Set, NULL, NULL) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_RegisterEnumConfig(ctx, "mode", 1, VALKEYMODULE_CONFIG_DEFAULT, mode_names, mode_values, 3, CfgMode_Get, CfgMode_Set, NULL, NULL) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_RegisterNumericConfig(ctx, "frozen", 5, VALKEYMODULE_CONFIG_IMMUTABLE, 0, 100, CfgLimit_Get, NULL, NULL, NULL) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    if (ValkeyModule_LoadConfigs(ctx) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;

    if (ValkeyModule_RegisterInfoFunc(ctx, Info_Callback) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;
    ValkeyModule_RegisterAuthCallback(ctx, Auth_Callback);
    /* Blocking for authentication is possible only inside an authentication callback */
    if (ValkeyModule_BlockClientOnAuth(ctx, Auth_Reply, NULL) != NULL) return VALKEYMODULE_ERR;
    ValkeyModule_RegisterClusterMessageReceiver(ctx, 7, Cluster_Receiver);

    if (ValkeyModule_SubscribeToKeyspaceEvents(ctx,
            VALKEYMODULE_NOTIFY_STRING | VALKEYMODULE_NOTIFY_HASH | VALKEYMODULE_NOTIFY_LIST | VALKEYMODULE_NOTIFY_GENERIC | VALKEYMODULE_NOTIFY_MODULE |
                VALKEYMODULE_NOTIFY_EXPIRED,
            Keyspace_Callback) != VALKEYMODULE_OK) return VALKEYMODULE_ERR;

    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_FlushDB, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Persistence, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Loading, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Config, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_ModuleChange, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_SwapDB, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_CronLoop, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Shutdown, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_ReplicationRoleChanged, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_ReplicaChange, Server_Event);
    ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_PrimaryLinkChange, Server_Event);
    if (subscribe_clients) ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_ClientChange, Server_Event);

    Detached = ValkeyModule_GetDetachedThreadSafeContext(ctx);
    if (Detached == NULL) return VALKEYMODULE_ERR;

    /* A module that fails to load leaves nothing behind */
    return fail_load ? VALKEYMODULE_ERR : VALKEYMODULE_OK;
}

int ValkeyModule_OnUnload(ValkeyModuleCtx *ctx) {
    VALKEYMODULE_NOT_USED(ctx);
    UnloadCalls++;
    if (LoopPipe[0] != -1) {
        /* Still watched: the host forgets the descriptors of a module it unloads */
        close(LoopPipe[0]);
        close(LoopPipe[1]);
        LoopPipe[0] = LoopPipe[1] = -1;
    }
    if (Filter) {
        ValkeyModule_UnregisterCommandFilter(ctx, Filter);
        Filter = NULL;
    }
    if (Detached) {
        ValkeyModule_FreeThreadSafeContext(Detached);
        Detached = NULL;
    }
    if (CfgName) {
        ValkeyModule_FreeString(NULL, CfgName);
        CfgName = NULL;
    }
    return VALKEYMODULE_OK;
}
