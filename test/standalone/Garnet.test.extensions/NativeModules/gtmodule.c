// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

/*
 * gtmodule: a native module written against the Valkey module API (valkeymodule.h), used to test Garnet's
 * native module host. It exercises replies, strings, keys of the built-in types, Call, propagation, and a
 * module data type with RDB and AUX callbacks.
 */

#include "valkeymodule.h"

#include <string.h>

static ValkeyModuleType *CounterType;

/* Module-global state saved through the type's aux callbacks: the sum of all increments ever applied. */
static long long TotalIncrements = 0;
static long long FreedCounters = 0;
static long long LoadArgCount = 0;
static long long PingInOnLoad = 0;
static long long ConfigLimit = -1;

typedef struct Counter {
    long long value;
    long long updates;
} Counter;

/* GT.HELLO [name]: simple string reply; tests argument access. */
static int Hello_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc > 2) return ValkeyModule_WrongArity(ctx);
    if (argc == 1) return ValkeyModule_ReplyWithSimpleString(ctx, "hello");
    size_t len;
    const char *name = ValkeyModule_StringPtrLen(argv[1], &len);
    ValkeyModuleString *msg = ValkeyModule_CreateStringPrintf(ctx, "hello %.*s (%zu)", (int)len, name, len);
    ValkeyModule_ReplyWithString(ctx, msg);
    ValkeyModule_FreeString(ctx, msg);
    return VALKEYMODULE_OK;
}

/* GT.REPLY: one reply of every shape, with postponed lengths. */
static int Reply_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_LEN);
    ValkeyModule_ReplyWithLongLong(ctx, 42);
    ValkeyModule_ReplyWithSimpleString(ctx, "simple");
    ValkeyModule_ReplyWithStringBuffer(ctx, "buf\0fer", 7);
    ValkeyModule_ReplyWithCString(ctx, "cstring");
    ValkeyModule_ReplyWithNull(ctx);
    ValkeyModule_ReplyWithDouble(ctx, 1.5);
    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_LEN);
    ValkeyModule_ReplyWithLongLong(ctx, 1);
    ValkeyModule_ReplyWithLongLong(ctx, 2);
    ValkeyModule_ReplySetArrayLength(ctx, 2);
    ValkeyModule_ReplyWithEmptyArray(ctx);
    ValkeyModule_ReplySetArrayLength(ctx, 8);
    return VALKEYMODULE_OK;
}

/* GT.ERROR code: a formatted error reply. */
static int Error_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    long long code = 0;
    ValkeyModule_StringToLongLong(argv[1], &code);
    return ValkeyModule_ReplyWithErrorFormat(ctx, "ERR formatted %lld %s %.2f", code, "text", 1.5);
}

/* GT.INCR key: increments a numeric string through the low-level key API; the key is declared (1,1,1). */
static int Incr_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_AutoMemory(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    int type = ValkeyModule_KeyType(key);
    long long value = 0;
    if (type == VALKEYMODULE_KEYTYPE_STRING) {
        size_t len;
        char *data = ValkeyModule_StringDMA(key, &len, VALKEYMODULE_READ);
        ValkeyModuleString *current = ValkeyModule_CreateString(ctx, data, len);
        if (ValkeyModule_StringToLongLong(current, &value) != VALKEYMODULE_OK)
            return ValkeyModule_ReplyWithError(ctx, "ERR value is not an integer");
    } else if (type != VALKEYMODULE_KEYTYPE_EMPTY) {
        return ValkeyModule_ReplyWithError(ctx, VALKEYMODULE_ERRORMSG_WRONGTYPE);
    }
    value++;
    ValkeyModule_StringSet(key, ValkeyModule_CreateStringFromLongLong(ctx, value));
    ValkeyModule_CloseKey(key);
    ValkeyModule_ReplicateVerbatim(ctx);
    return ValkeyModule_ReplyWithLongLong(ctx, value);
}

/* GT.CALL cmd [arg ...]: runs a command through ValkeyModule_Call and returns its reply. */
static int Call_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc < 2) return ValkeyModule_WrongArity(ctx);
    const char *cmd = ValkeyModule_StringPtrLen(argv[1], NULL);
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, cmd, "!v", argv + 2, (size_t)(argc - 2));
    if (reply == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR call failed");
    ValkeyModule_ReplyWithCallReply(ctx, reply);
    ValkeyModule_FreeCallReply(reply);
    return VALKEYMODULE_OK;
}

/* GT.CALLTYPES: checks the call-reply accessors against known commands; replies OK or the first mismatch. */
static int CallTypes_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModuleCallReply *r;

    r = ValkeyModule_Call(ctx, "SET", "cc", "gt:calltypes", "abc");
    if (!r || ValkeyModule_CallReplyType(r) != VALKEYMODULE_REPLY_STRING) return ValkeyModule_ReplyWithError(ctx, "ERR SET type");
    ValkeyModule_FreeCallReply(r);

    r = ValkeyModule_Call(ctx, "STRLEN", "c", "gt:calltypes");
    if (!r || ValkeyModule_CallReplyType(r) != VALKEYMODULE_REPLY_INTEGER || ValkeyModule_CallReplyInteger(r) != 3)
        return ValkeyModule_ReplyWithError(ctx, "ERR STRLEN");
    ValkeyModule_FreeCallReply(r);

    r = ValkeyModule_Call(ctx, "RPUSH", "ccl", "gt:calllist", "x", (long long)17);
    if (!r || ValkeyModule_CallReplyInteger(r) < 2) return ValkeyModule_ReplyWithError(ctx, "ERR RPUSH");
    ValkeyModule_FreeCallReply(r);

    r = ValkeyModule_Call(ctx, "LRANGE", "ccc", "gt:calllist", "0", "1");
    if (!r || ValkeyModule_CallReplyType(r) != VALKEYMODULE_REPLY_ARRAY || ValkeyModule_CallReplyLength(r) != 2)
        return ValkeyModule_ReplyWithError(ctx, "ERR LRANGE shape");
    size_t len;
    const char *second = ValkeyModule_CallReplyStringPtr(ValkeyModule_CallReplyArrayElement(r, 1), &len);
    if (len != 2 || memcmp(second, "17", 2) != 0) return ValkeyModule_ReplyWithError(ctx, "ERR LRANGE element");
    ValkeyModule_FreeCallReply(r);

    r = ValkeyModule_Call(ctx, "GET", "c", "gt:nosuchkey");
    if (!r || ValkeyModule_CallReplyType(r) != VALKEYMODULE_REPLY_NULL) return ValkeyModule_ReplyWithError(ctx, "ERR GET null");
    ValkeyModule_FreeCallReply(r);

    r = ValkeyModule_Call(ctx, "LPUSH", "cc", "gt:calltypes", "x");
    if (!r || ValkeyModule_CallReplyType(r) != VALKEYMODULE_REPLY_ERROR) return ValkeyModule_ReplyWithError(ctx, "ERR wrongtype");
    ValkeyModule_FreeCallReply(r);

    /* A command that may not be called from a module is refused before it runs */
    r = ValkeyModule_Call(ctx, "FLUSHALL", "");
    if (r != NULL) return ValkeyModule_ReplyWithError(ctx, "ERR FLUSHALL allowed");

    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* GT.HASH key field value: HashSet + HashGet (variadic, RedisModuleString fields). */
static int Hash_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 4) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_AutoMemory(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    ValkeyModule_HashSet(key, VALKEYMODULE_HASH_NONE, argv[2], argv[3], NULL);
    ValkeyModule_HashSet(key, VALKEYMODULE_HASH_CFIELDS, "cfield", argv[3], "gone", argv[3], NULL);
    ValkeyModule_HashSet(key, VALKEYMODULE_HASH_CFIELDS, "gone", VALKEYMODULE_HASH_DELETE, NULL);

    ValkeyModuleString *value = NULL, *cvalue = NULL;
    int exists = -1, goneExists = -1;
    ValkeyModule_HashGet(key, VALKEYMODULE_HASH_NONE, argv[2], &value, NULL);
    ValkeyModule_HashGet(key, VALKEYMODULE_HASH_CFIELDS, "cfield", &cvalue, NULL);
    ValkeyModule_HashGet(key, VALKEYMODULE_HASH_CFIELDS | VALKEYMODULE_HASH_EXISTS, "cfield", &exists, "gone", &goneExists, NULL);

    ValkeyModule_ReplyWithArray(ctx, 5);
    ValkeyModule_ReplyWithString(ctx, value);
    ValkeyModule_ReplyWithString(ctx, cvalue);
    ValkeyModule_ReplyWithLongLong(ctx, exists);
    ValkeyModule_ReplyWithLongLong(ctx, goneExists);
    ValkeyModule_ReplyWithLongLong(ctx, (long long)ValkeyModule_ValueLength(key));
    ValkeyModule_ReplicateVerbatim(ctx);
    return VALKEYMODULE_OK;
}

/* GT.LIST key value: pushes value at both ends and pops the head. */
static int List_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_AutoMemory(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    ValkeyModule_ListPush(key, VALKEYMODULE_LIST_TAIL, argv[2]);
    ValkeyModule_ListPush(key, VALKEYMODULE_LIST_HEAD, ValkeyModule_CreateString(ctx, "head", 4));
    ValkeyModuleString *popped = ValkeyModule_ListPop(key, VALKEYMODULE_LIST_HEAD);
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithString(ctx, popped);
    ValkeyModule_ReplyWithLongLong(ctx, (long long)ValkeyModule_ValueLength(key));
    ValkeyModule_ReplicateVerbatim(ctx);
    return VALKEYMODULE_OK;
}

/* GT.ZSET key: adds members and walks a score range. */
static int Zset_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModule_AutoMemory(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    const char *members[] = {"a", "b", "c", "d"};
    for (int i = 0; i < 4; i++) {
        int flags = 0;
        ValkeyModule_ZsetAdd(key, (double)(i + 1), ValkeyModule_CreateString(ctx, members[i], 1), &flags);
        if (!(flags & VALKEYMODULE_ZADD_ADDED)) return ValkeyModule_ReplyWithError(ctx, "ERR not added");
    }
    double newscore = 0;
    ValkeyModule_ZsetIncrby(key, 10, ValkeyModule_CreateString(ctx, "a", 1), NULL, &newscore);
    int deleted = 0;
    ValkeyModule_ZsetRem(key, ValkeyModule_CreateString(ctx, "d", 1), &deleted);

    ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_LEN);
    long count = 0;
    ValkeyModule_ZsetFirstInScoreRange(key, 2, 11, 0, 0);
    while (!ValkeyModule_ZsetRangeEndReached(key)) {
        double score;
        ValkeyModuleString *member = ValkeyModule_ZsetRangeCurrentElement(key, &score);
        ValkeyModule_ReplyWithString(ctx, member);
        ValkeyModule_ReplyWithDouble(ctx, score);
        count += 2;
        ValkeyModule_ZsetRangeNext(key);
    }
    ValkeyModule_ZsetRangeStop(key);
    ValkeyModule_ReplyWithLongLong(ctx, deleted);
    ValkeyModule_ReplySetArrayLength(ctx, count + 1);
    ValkeyModule_ReplicateVerbatim(ctx);
    return VALKEYMODULE_OK;
}

/* GT.LATE key value: the command declares no key; the key is locked when it is opened. */
static int Late_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    if (key == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR could not open key");
    ValkeyModule_StringSet(key, argv[2]);
    ValkeyModule_CloseKey(key);
    ValkeyModule_Replicate(ctx, "SET", "ss", argv[1], argv[2]);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* GT.EXPIRE key ms: sets and reads back a relative expiration. */
static int Expire_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    long long ms;
    if (ValkeyModule_StringToLongLong(argv[2], &ms) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR ms");
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    if (ValkeyModule_KeyType(key) == VALKEYMODULE_KEYTYPE_EMPTY) {
        ValkeyModule_CloseKey(key);
        return ValkeyModule_ReplyWithLongLong(ctx, -2);
    }
    mstime_t before = ValkeyModule_GetExpire(key);
    ValkeyModule_SetExpire(key, ms);
    mstime_t after = ValkeyModule_GetExpire(key);
    ValkeyModule_CloseKey(key);
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, before);
    return ValkeyModule_ReplyWithLongLong(ctx, after > 0 && after <= ms ? 1 : 0);
}

/* ------------------------------------------------------------------ data type "gtcounter" */

static void *Counter_RdbLoad(ValkeyModuleIO *rdb, int encver) {
    if (encver != 1) return NULL;
    Counter *c = ValkeyModule_Alloc(sizeof(*c));
    c->value = ValkeyModule_LoadSigned(rdb);
    c->updates = (long long)ValkeyModule_LoadUnsigned(rdb);
    size_t len;
    char *tag = ValkeyModule_LoadStringBuffer(rdb, &len);
    int ok = tag != NULL && len == 3 && memcmp(tag, "cnt", 3) == 0;
    if (tag) ValkeyModule_Free(tag);
    if (!ok || ValkeyModule_IsIOError(rdb)) {
        ValkeyModule_Free(c);
        return NULL;
    }
    return c;
}

static void Counter_RdbSave(ValkeyModuleIO *rdb, void *value) {
    Counter *c = value;
    ValkeyModule_SaveSigned(rdb, c->value);
    ValkeyModule_SaveUnsigned(rdb, (uint64_t)c->updates);
    ValkeyModule_SaveStringBuffer(rdb, "cnt", 3);
}

static void Counter_Free(void *value) {
    FreedCounters++;
    ValkeyModule_Free(value);
}

static size_t Counter_MemUsage(const void *value) {
    VALKEYMODULE_NOT_USED(value);
    return sizeof(Counter);
}

static void Counter_AuxSave(ValkeyModuleIO *rdb, int when) {
    if (when == VALKEYMODULE_AUX_BEFORE_RDB) ValkeyModule_SaveSigned(rdb, TotalIncrements);
}

static int Counter_AuxLoad(ValkeyModuleIO *rdb, int encver, int when) {
    VALKEYMODULE_NOT_USED(encver);
    if (when == VALKEYMODULE_AUX_BEFORE_RDB) TotalIncrements = ValkeyModule_LoadSigned(rdb);
    return VALKEYMODULE_OK;
}

/* GT.CNT.INCR key by: creates or updates a counter value. */
static int CounterIncr_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    long long by;
    if (ValkeyModule_StringToLongLong(argv[2], &by) != VALKEYMODULE_OK)
        return ValkeyModule_ReplyWithError(ctx, "ERR increment is not an integer");

    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    int type = ValkeyModule_KeyType(key);
    Counter *c;
    if (type == VALKEYMODULE_KEYTYPE_EMPTY) {
        c = ValkeyModule_Calloc(1, sizeof(*c));
        ValkeyModule_ModuleTypeSetValue(key, CounterType, c);
    } else if (type == VALKEYMODULE_KEYTYPE_MODULE && ValkeyModule_ModuleTypeGetType(key) == CounterType) {
        c = ValkeyModule_ModuleTypeGetValue(key);
    } else {
        ValkeyModule_CloseKey(key);
        return ValkeyModule_ReplyWithError(ctx, VALKEYMODULE_ERRORMSG_WRONGTYPE);
    }

    c->value += by;
    c->updates++;
    TotalIncrements += by;
    ValkeyModule_CloseKey(key);
    ValkeyModule_ReplicateVerbatim(ctx);
    return ValkeyModule_ReplyWithLongLong(ctx, c->value);
}

/* GT.CNT.GET key: [value, updates] of a counter, or null. */
static int CounterGet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ);
    if (key == NULL) return ValkeyModule_ReplyWithNull(ctx);
    if (ValkeyModule_ModuleTypeGetType(key) != CounterType) {
        ValkeyModule_CloseKey(key);
        return ValkeyModule_ReplyWithError(ctx, VALKEYMODULE_ERRORMSG_WRONGTYPE);
    }
    Counter *c = ValkeyModule_ModuleTypeGetValue(key);
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, c->value);
    ValkeyModule_ReplyWithLongLong(ctx, c->updates);
    ValkeyModule_CloseKey(key);
    return VALKEYMODULE_OK;
}

/* GT.STATS: [total increments, freed counters, OnLoad argc, ping-in-OnLoad worked, numeric config]. */
static int Stats_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModule_ReplyWithArray(ctx, 5);
    ValkeyModule_ReplyWithLongLong(ctx, TotalIncrements);
    ValkeyModule_ReplyWithLongLong(ctx, FreedCounters);
    ValkeyModule_ReplyWithLongLong(ctx, LoadArgCount);
    ValkeyModule_ReplyWithLongLong(ctx, PingInOnLoad);
    return ValkeyModule_ReplyWithLongLong(ctx, ConfigLimit);
}

/* ------------------------------------------------------------------ timers */

static void Timer_Callback(ValkeyModuleCtx *ctx, void *data) {
    /* data is a retained key name; the timer increments it and propagates the increment */
    ValkeyModuleString *keyname = data;
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "INCR", "!s", keyname);
    if (reply) ValkeyModule_FreeCallReply(reply);
    ValkeyModule_FreeString(ctx, keyname);
}

/* GT.TIMER key ms: after ms milliseconds, increments key from a timer callback. Replies with the timer id. */
static int Timer_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    long long ms;
    if (ValkeyModule_StringToLongLong(argv[2], &ms) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR ms");
    ValkeyModule_RetainString(ctx, argv[1]);
    ValkeyModuleTimerID id = ValkeyModule_CreateTimer(ctx, ms, Timer_Callback, argv[1]);
    uint64_t remaining = 0;
    void *data = NULL;
    if (ValkeyModule_GetTimerInfo(ctx, id, &remaining, &data) != VALKEYMODULE_OK || data != argv[1])
        return ValkeyModule_ReplyWithError(ctx, "ERR timer info");
    return ValkeyModule_ReplyWithLongLong(ctx, (long long)id);
}

/* GT.TIMER.STOP id: stops a timer; replies 1 if it was pending. */
static int TimerStop_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    long long id;
    if (ValkeyModule_StringToLongLong(argv[1], &id) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR id");
    void *data = NULL;
    if (ValkeyModule_StopTimer(ctx, (ValkeyModuleTimerID)id, &data) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithLongLong(ctx, 0);
    ValkeyModule_FreeString(ctx, data);
    return ValkeyModule_ReplyWithLongLong(ctx, 1);
}

/* ------------------------------------------------------------------ dictionary API */

/* GT.DICT: a self-test of the dictionary API; replies OK or the first failed check. */
static int Dict_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModuleDict *d = ValkeyModule_CreateDict(ctx);
    if (d == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR create");

    if (ValkeyModule_DictSetC(d, "b", 1, (void *)2) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR set b");
    if (ValkeyModule_DictSetC(d, "a", 1, (void *)1) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR set a");
    if (ValkeyModule_DictSetC(d, "d", 1, (void *)4) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR set d");
    if (ValkeyModule_DictSetC(d, "a", 1, (void *)9) != VALKEYMODULE_ERR) return ValkeyModule_ReplyWithError(ctx, "ERR set existing");
    if (ValkeyModule_DictReplaceC(d, "c", 1, (void *)3) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR replace");
    if (ValkeyModule_DictSize(d) != 4) return ValkeyModule_ReplyWithError(ctx, "ERR size");
    if (ValkeyModule_MallocSizeDict(d) < 4) return ValkeyModule_ReplyWithError(ctx, "ERR malloc size");

    int nokey = 0;
    if (ValkeyModule_DictGetC(d, "c", 1, &nokey) != (void *)3 || nokey) return ValkeyModule_ReplyWithError(ctx, "ERR get c");
    if (ValkeyModule_DictGetC(d, "zz", 2, &nokey) != NULL || !nokey) return ValkeyModule_ReplyWithError(ctx, "ERR get missing");

    /* Forward from ">= b": b c d */
    char seen[16];
    size_t n = 0, keylen;
    void *data;
    char *key;
    ValkeyModuleDictIter *it = ValkeyModule_DictIteratorStartC(d, ">=", "b", 1);
    while ((key = ValkeyModule_DictNextC(it, &keylen, &data)) != NULL) seen[n++] = key[0];
    if (n != 3 || memcmp(seen, "bcd", 3) != 0) return ValkeyModule_ReplyWithError(ctx, "ERR forward");

    /* Backward from the end: d c b a */
    n = 0;
    ValkeyModule_DictIteratorReseekC(it, "$", NULL, 0);
    while ((key = ValkeyModule_DictPrevC(it, &keylen, &data)) != NULL) seen[n++] = key[0];
    if (n != 4 || memcmp(seen, "dcba", 4) != 0) return ValkeyModule_ReplyWithError(ctx, "ERR backward");
    ValkeyModule_DictIteratorStop(it);

    void *old = NULL;
    if (ValkeyModule_DictDelC(d, "b", 1, &old) != VALKEYMODULE_OK || old != (void *)2) return ValkeyModule_ReplyWithError(ctx, "ERR del");
    if (ValkeyModule_DictDelC(d, "b", 1, NULL) != VALKEYMODULE_ERR) return ValkeyModule_ReplyWithError(ctx, "ERR del twice");
    if (ValkeyModule_DictSize(d) != 3) return ValkeyModule_ReplyWithError(ctx, "ERR size after del");

    ValkeyModule_FreeDict(ctx, d);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* ------------------------------------------------------------------ subcommands */

/* GT.SUB SET key value / GT.SUB GET key / GT.SUB NAME */
static int SubSet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 4) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "SET", "!ss", argv[2], argv[3]);
    if (reply == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR call failed");
    ValkeyModule_ReplyWithCallReply(ctx, reply);
    ValkeyModule_FreeCallReply(reply);
    return VALKEYMODULE_OK;
}

static int SubGet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "GET", "s", argv[2]);
    if (reply == NULL) return ValkeyModule_ReplyWithError(ctx, "ERR call failed");
    ValkeyModule_ReplyWithCallReply(ctx, reply);
    ValkeyModule_FreeCallReply(reply);
    return VALKEYMODULE_OK;
}

static int SubName_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    return ValkeyModule_ReplyWithCString(ctx, ValkeyModule_GetCurrentCommandName(ctx));
}

/* ------------------------------------------------------------------ a second data type, measured the newer way */

static ValkeyModuleType *BlobType;
static long long BlobUsageCalls = 0;
static long long BlobUsageKeyKnown = 0;

typedef struct Blob {
    size_t size;
    char *bytes;
} Blob;

static void *Blob_RdbLoad(ValkeyModuleIO *rdb, int encver) {
    if (encver != 1) return NULL;
    Blob *b = ValkeyModule_Alloc(sizeof(*b));
    b->bytes = ValkeyModule_LoadStringBuffer(rdb, &b->size);
    if (b->bytes == NULL || ValkeyModule_IsIOError(rdb)) {
        ValkeyModule_Free(b);
        return NULL;
    }
    return b;
}

static void Blob_RdbSave(ValkeyModuleIO *rdb, void *value) {
    Blob *b = value;
    ValkeyModule_SaveStringBuffer(rdb, b->bytes, b->size);
}

static void Blob_Free(void *value) {
    Blob *b = value;
    ValkeyModule_Free(b->bytes);
    ValkeyModule_Free(b);
}

/* mem_usage2 only: the form that is also given the key and a sample size */
static size_t Blob_MemUsage2(ValkeyModuleKeyOptCtx *ctx, const void *value, size_t sample_size) {
    VALKEYMODULE_NOT_USED(sample_size);
    const Blob *b = value;
    BlobUsageCalls++;
    if (ValkeyModule_GetKeyNameFromOptCtx(ctx) != NULL && ValkeyModule_GetDbIdFromOptCtx(ctx) == 0) BlobUsageKeyKnown++;
    return sizeof(*b) + b->size;
}

/* GT.BLOB.SET key size: a value of the blob type holding size bytes. */
static int BlobSet_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    long long size;
    if (ValkeyModule_StringToLongLong(argv[2], &size) != VALKEYMODULE_OK || size < 0) return ValkeyModule_ReplyWithError(ctx, "ERR invalid size");

    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ | VALKEYMODULE_WRITE);
    Blob *b = ValkeyModule_Alloc(sizeof(*b));
    b->size = (size_t)size;
    b->bytes = ValkeyModule_Alloc(b->size + 1);
    memset(b->bytes, 'b', b->size);
    if (ValkeyModule_ModuleTypeSetValue(key, BlobType, b) != VALKEYMODULE_OK) {
        Blob_Free(b);
        ValkeyModule_CloseKey(key);
        return ValkeyModule_ReplyWithError(ctx, "ERR cannot set the value");
    }
    ValkeyModule_CloseKey(key);
    ValkeyModule_ReplicateVerbatim(ctx);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* GT.BLOB.LEN key: the size of a blob (nil if the key does not hold one), then [mem_usage2 calls, calls that were
 * given a key name]. */
static int BlobLen_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_READ);
    ValkeyModule_ReplyWithArray(ctx, 3);
    if (key != NULL && ValkeyModule_ModuleTypeGetType(key) == BlobType) {
        Blob *b = ValkeyModule_ModuleTypeGetValue(key);
        ValkeyModule_ReplyWithLongLong(ctx, (long long)b->size);
    } else {
        ValkeyModule_ReplyWithNull(ctx);
    }
    if (key) ValkeyModule_CloseKey(key);
    ValkeyModule_ReplyWithLongLong(ctx, BlobUsageCalls);
    ValkeyModule_ReplyWithLongLong(ctx, BlobUsageKeyKnown);
    return VALKEYMODULE_OK;
}

/* GT.RUNTIMEARGS [arg ...]: replace the arguments the module reports it was loaded with. */
static int RuntimeArgs_Command(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (ValkeyModule_UpdateRuntimeArgs(ctx, argv + 1, argc - 1) != VALKEYMODULE_OK) return ValkeyModule_ReplyWithError(ctx, "ERR update failed");
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

/* ------------------------------------------------------------------ configuration */

static long long ConfigLimit_Get(const char *name, void *privdata) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    return ConfigLimit;
}

static int ConfigLimit_Set(const char *name, long long value, void *privdata, ValkeyModuleString **err) {
    VALKEYMODULE_NOT_USED(name);
    VALKEYMODULE_NOT_USED(privdata);
    VALKEYMODULE_NOT_USED(err);
    ConfigLimit = value;
    return VALKEYMODULE_OK;
}

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (ValkeyModule_Init(ctx, "gtmodule", 3, VALKEYMODULE_APIVER_1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;

    /* "fail" as the first argument makes the load fail (tests the failure path) */
    if (argc > 0) {
        size_t len;
        const char *first = ValkeyModule_StringPtrLen(argv[0], &len);
        if (len == 4 && memcmp(first, "fail", 4) == 0) return VALKEYMODULE_ERR;
    }
    LoadArgCount = argc;
    TotalIncrements = 0;
    FreedCounters = 0;

    /* A Call inside OnLoad works as in a command */
    ValkeyModuleCallReply *pong = ValkeyModule_Call(ctx, "PING", "");
    size_t ponglen = 0;
    PingInOnLoad = pong != NULL && ValkeyModule_CallReplyType(pong) == VALKEYMODULE_REPLY_STRING &&
                   ValkeyModule_CallReplyStringPtr(pong, &ponglen) != NULL && ponglen == 4;
    if (pong) ValkeyModule_FreeCallReply(pong);

    /* A numeric configuration parameter, applied from its default by LoadConfigs */
    ConfigLimit = -1;
    if (ValkeyModule_RegisterNumericConfig(ctx, "limit", 77, VALKEYMODULE_CONFIG_DEFAULT, 0, 1000, ConfigLimit_Get, ConfigLimit_Set, NULL, NULL) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;
    if (ValkeyModule_LoadConfigs(ctx) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;

    ValkeyModuleTypeMethods tm = {
        .version = VALKEYMODULE_TYPE_METHOD_VERSION,
        .rdb_load = Counter_RdbLoad,
        .rdb_save = Counter_RdbSave,
        .free = Counter_Free,
        .mem_usage = Counter_MemUsage,
        .aux_load = Counter_AuxLoad,
        .aux_save = Counter_AuxSave,
        .aux_save_triggers = VALKEYMODULE_AUX_BEFORE_RDB,
    };
    CounterType = ValkeyModule_CreateDataType(ctx, "gtcounter", 1, &tm);
    if (CounterType == NULL) return VALKEYMODULE_ERR;

    ValkeyModuleTypeMethods blob = {
        .version = VALKEYMODULE_TYPE_METHOD_VERSION,
        .rdb_load = Blob_RdbLoad,
        .rdb_save = Blob_RdbSave,
        .free = Blob_Free,
        .mem_usage2 = Blob_MemUsage2,
    };
    BlobType = ValkeyModule_CreateDataType(ctx, "gtblobtyp", 1, &blob);
    if (BlobType == NULL) return VALKEYMODULE_ERR;
    BlobUsageCalls = 0;
    BlobUsageKeyKnown = 0;

    if (ValkeyModule_CreateCommand(ctx, "gt.hello", Hello_Command, "readonly fast", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.reply", Reply_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.error", Error_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.incr", Incr_Command, "write deny-oom", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.call", Call_Command, "write", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.calltypes", CallTypes_Command, "write", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.hash", Hash_Command, "write", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.list", List_Command, "write", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.zset", Zset_Command, "write", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.late", Late_Command, "write", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.expire", Expire_Command, "write", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.cnt.incr", CounterIncr_Command, "write deny-oom", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.cnt.get", CounterGet_Command, "readonly", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.stats", Stats_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.timer", Timer_Command, "write", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.timer.stop", TimerStop_Command, "write", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.dict", Dict_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.blob.set", BlobSet_Command, "write deny-oom", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.blob.len", BlobLen_Command, "readonly", 1, 1, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.runtimeargs", RuntimeArgs_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;

    /* A container command with subcommands; names with special characters are refused */
    if (ValkeyModule_CreateCommand(ctx, "gt.bad name", Stats_Command, "", 0, 0, 0) != VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateCommand(ctx, "gt.sub", NULL, "", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    ValkeyModuleCommand *parent = ValkeyModule_GetCommand(ctx, "gt.sub");
    if (parent == NULL) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateSubcommand(parent, "set", SubSet_Command, "write", 2, 2, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateSubcommand(parent, "get", SubGet_Command, "readonly", 2, 2, 1) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateSubcommand(parent, "name", SubName_Command, "readonly", 0, 0, 0) == VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_CreateSubcommand(parent, "bad|name", SubName_Command, "", 0, 0, 0) != VALKEYMODULE_ERR) return VALKEYMODULE_ERR;
    if (ValkeyModule_GetCommand(ctx, "gt.sub|get") == NULL) return VALKEYMODULE_ERR;

    ValkeyModule_Log(ctx, "notice", "gtmodule loaded with %d argument(s)", argc);
    return VALKEYMODULE_OK;
}
