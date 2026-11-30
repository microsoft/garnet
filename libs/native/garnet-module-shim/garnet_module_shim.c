// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

/*
 * garnet-module-shim: the native half of Garnet's host for modules written against the Valkey module API.
 *
 * Almost all of the module API is implemented in managed code (Garnet.server, [UnmanagedCallersOnly] functions).
 * This shim exists only for what managed code cannot express:
 *
 *   - variadic entry points (Call, Replicate, EmitAOF, Log, LogIOError, ReplyWithErrorFormat,
 *     ReplyWithCustomErrorFormat, CreateStringPrintf, HashSet, HashGet), which are marshalled into flat
 *     argument arrays and forwarded to the managed host;
 *   - 'long double' parameters and return values, which are converted to and from double;
 *   - the allocator (malloc family) and StringPtrLen, kept native because modules call them on every hot path;
 *   - generic stubs for API names that the registry resolves but Garnet does not implement.
 *
 * The shim defines no module-visible struct layouts other than ValkeyModuleString (GmsString below), whose
 * layout it shares with the managed host.
 */

#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <malloc.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/stat.h>
#include <unistd.h>

#define GMS_EXPORT __attribute__((visibility("default")))

/* Layout shared with the managed host (NativeModuleString). 'ptr' is always NUL-terminated. */
typedef struct GmsString {
    char *ptr;
    size_t len;
    int32_t refcount;
    uint32_t flags;
} GmsString;

/* Callbacks into the managed host; filled in once by gms_init. */
typedef struct GmsHost {
    void *(*call)(void *ctx, const char *cmd, const char *flags, int argc, const void **argv, const size_t *argl, int *err);
    int (*replicate)(void *ctx, const char *cmd, const char *flags, int argc, const void **argv, const size_t *argl);
    void (*emit_aof)(void *io, const char *cmd, int argc, const void **argv, const size_t *argl);
    void (*log)(void *ctx, const char *level, const char *msg, size_t len);
    void (*log_io)(void *io, const char *level, const char *msg, size_t len);
    int (*reply_error)(void *ctx, const char *msg, size_t len);
    void *(*create_string)(void *ctx, const char *ptr, size_t len);
    int (*hash_set)(void *key, int flags, int count, const void **fields, const size_t *fieldl, const void **vals, const size_t *vall, int *err);
    int (*hash_get)(void *key, int flags, const void *field, size_t fieldlen, void *out);
    int (*reply_double)(void *ctx, double d);
    void *(*create_string_from_double)(void *ctx, double d);
    int (*string_to_double)(const void *str, double *d);
    void (*save_double)(void *io, double d);
    double (*load_double)(void *io);
} GmsHost;

static GmsHost gms_host;

GMS_EXPORT void gms_init(const GmsHost *host) { gms_host = *host; }

/* ------------------------------------------------------------------ allocator */

static void gms_oom(size_t bytes) {
    fprintf(stderr, "garnet-module-shim: out of memory allocating %zu bytes\n", bytes);
    abort();
}

static void *VM_Alloc(size_t bytes) {
    void *p = malloc(bytes ? bytes : 1);
    if (!p) gms_oom(bytes);
    return p;
}
static void *VM_TryAlloc(size_t bytes) { return malloc(bytes ? bytes : 1); }
static void *VM_Calloc(size_t nmemb, size_t size) {
    void *p = calloc(nmemb ? nmemb : 1, size ? size : 1);
    if (!p) gms_oom(nmemb * size);
    return p;
}
static void *VM_TryCalloc(size_t nmemb, size_t size) { return calloc(nmemb ? nmemb : 1, size ? size : 1); }
static void *VM_Realloc(void *ptr, size_t bytes) {
    void *p = realloc(ptr, bytes ? bytes : 1);
    if (!p) gms_oom(bytes);
    return p;
}
static void *VM_TryRealloc(void *ptr, size_t bytes) { return realloc(ptr, bytes ? bytes : 1); }
static void VM_Free(void *ptr) { free(ptr); }
static char *VM_Strdup(const char *str) {
    size_t len = strlen(str) + 1;
    char *copy = VM_Alloc(len);
    memcpy(copy, str, len);
    return copy;
}
static size_t VM_MallocSize(void *ptr) { return ptr ? malloc_usable_size(ptr) : 0; }
static size_t VM_MallocUsableSize(void *ptr) { return ptr ? malloc_usable_size(ptr) : 0; }

/* ------------------------------------------------------------------ strings */

static const char *VM_StringPtrLen(const GmsString *str, size_t *len) {
    if (str == NULL) {
        static const char errmsg[] = "(NULL string reply referenced in module)";
        if (len) *len = sizeof(errmsg) - 1;
        return errmsg;
    }
    if (len) *len = str->len;
    return str->ptr;
}

/* ------------------------------------------------------------------ printf-style entry points */

/* Formats into 'stack' when it fits, otherwise into a malloc'd buffer returned through 'heap'. */
static char *gms_vformat(char *stack, size_t stacklen, const char *fmt, va_list ap, size_t *len, char **heap) {
    va_list copy;
    va_copy(copy, ap);
    int n = vsnprintf(stack, stacklen, fmt, copy);
    va_end(copy);
    *heap = NULL;
    if (n < 0) {
        stack[0] = '\0';
        *len = 0;
        return stack;
    }
    if ((size_t)n < stacklen) {
        *len = (size_t)n;
        return stack;
    }
    *heap = VM_Alloc((size_t)n + 1);
    vsnprintf(*heap, (size_t)n + 1, fmt, ap);
    *len = (size_t)n;
    return *heap;
}

static void VM_Log(void *ctx, const char *level, const char *fmt, ...) {
    char stack[1024], *heap;
    size_t len;
    va_list ap;
    va_start(ap, fmt);
    char *msg = gms_vformat(stack, sizeof(stack), fmt, ap, &len, &heap);
    va_end(ap);
    gms_host.log(ctx, level, msg, len);
    free(heap);
}

static void VM_LogIOError(void *io, const char *level, const char *fmt, ...) {
    char stack[1024], *heap;
    size_t len;
    va_list ap;
    va_start(ap, fmt);
    char *msg = gms_vformat(stack, sizeof(stack), fmt, ap, &len, &heap);
    va_end(ap);
    gms_host.log_io(io, level, msg, len);
    free(heap);
}

static int VM_ReplyWithErrorFormat(void *ctx, const char *fmt, ...) {
    char stack[1024], *heap;
    size_t len;
    va_list ap;
    va_start(ap, fmt);
    char *msg = gms_vformat(stack, sizeof(stack), fmt, ap, &len, &heap);
    va_end(ap);
    int result = gms_host.reply_error(ctx, msg, len);
    free(heap);
    return result;
}

static int VM_ReplyWithCustomErrorFormat(void *ctx, int update_error_stats, const char *fmt, ...) {
    (void)update_error_stats;
    char stack[1024], *heap;
    size_t len;
    va_list ap;
    va_start(ap, fmt);
    char *msg = gms_vformat(stack, sizeof(stack), fmt, ap, &len, &heap);
    va_end(ap);
    int result = gms_host.reply_error(ctx, msg, len);
    free(heap);
    return result;
}

static void *VM_CreateStringPrintf(void *ctx, const char *fmt, ...) {
    char stack[1024], *heap;
    size_t len;
    va_list ap;
    va_start(ap, fmt);
    char *msg = gms_vformat(stack, sizeof(stack), fmt, ap, &len, &heap);
    va_end(ap);
    void *result = gms_host.create_string(ctx, msg, len);
    free(heap);
    return result;
}

/* ------------------------------------------------------------------ command-argument marshalling */

typedef struct GmsArgs {
    const void **argv;
    size_t *argl;
    int argc;
    char *numbers;       /* decimal text of 'l' arguments, 24 bytes each */
    char flags[32];      /* non-argument format characters, e.g. "!3EC" */
    const void *stack_argv[32];
    size_t stack_argl[32];
    char stack_numbers[8 * 24];
} GmsArgs;

static void gms_args_free(GmsArgs *args) {
    if (args->argv != args->stack_argv) free((void *)args->argv);
    if (args->argl != args->stack_argl) free(args->argl);
    if (args->numbers != args->stack_numbers) free(args->numbers);
}

/* Returns 0 on success, -1 on an invalid format. */
static int gms_args_collect(GmsArgs *args, const char *fmt, va_list ap) {
    int argc = 0, nlongs = 0;
    size_t nflags = 0;

    /* First pass: count */
    va_list count;
    va_copy(count, ap);
    for (const char *p = fmt; *p; p++) {
        switch (*p) {
        case 'c': (void)va_arg(count, const char *); argc++; break;
        case 's': (void)va_arg(count, void *); argc++; break;
        case 'b': (void)va_arg(count, const char *); (void)va_arg(count, size_t); argc++; break;
        case 'l': (void)va_arg(count, long long); argc++; nlongs++; break;
        case 'v': {
            (void)va_arg(count, void *);
            size_t n = va_arg(count, size_t);
            argc += (int)n;
            break;
        }
        default: nflags++; break;
        }
    }
    va_end(count);
    if (nflags >= sizeof(args->flags)) return -1;

    args->argv = argc <= 32 ? args->stack_argv : VM_Alloc(sizeof(void *) * (size_t)argc);
    args->argl = argc <= 32 ? args->stack_argl : VM_Alloc(sizeof(size_t) * (size_t)argc);
    args->numbers = nlongs <= 8 ? args->stack_numbers : VM_Alloc(24 * (size_t)nlongs);
    args->argc = argc;

    /* Second pass: fill */
    int i = 0, li = 0;
    size_t fi = 0;
    for (const char *p = fmt; *p; p++) {
        switch (*p) {
        case 'c': {
            const char *s = va_arg(ap, const char *);
            args->argv[i] = s;
            args->argl[i] = s ? strlen(s) : 0;
            i++;
            break;
        }
        case 's': {
            const GmsString *s = va_arg(ap, const GmsString *);
            args->argv[i] = s ? s->ptr : "";
            args->argl[i] = s ? s->len : 0;
            i++;
            break;
        }
        case 'b': {
            const char *s = va_arg(ap, const char *);
            size_t len = va_arg(ap, size_t);
            args->argv[i] = s;
            args->argl[i] = len;
            i++;
            break;
        }
        case 'l': {
            long long ll = va_arg(ap, long long);
            char *buf = args->numbers + 24 * li++;
            int n = snprintf(buf, 24, "%lld", ll);
            args->argv[i] = buf;
            args->argl[i] = (size_t)n;
            i++;
            break;
        }
        case 'v': {
            GmsString **v = va_arg(ap, GmsString **);
            size_t n = va_arg(ap, size_t);
            for (size_t j = 0; j < n; j++) {
                args->argv[i] = v[j] ? v[j]->ptr : "";
                args->argl[i] = v[j] ? v[j]->len : 0;
                i++;
            }
            break;
        }
        default: args->flags[fi++] = *p; break;
        }
    }
    args->flags[fi] = '\0';
    return 0;
}

static void *VM_Call(void *ctx, const char *cmdname, const char *fmt, ...) {
    GmsArgs args;
    va_list ap;
    va_start(ap, fmt);
    int rc = gms_args_collect(&args, fmt, ap);
    va_end(ap);
    if (rc != 0) {
        errno = EBADF;
        return NULL;
    }
    int err = 0;
    void *reply = gms_host.call(ctx, cmdname, args.flags, args.argc, args.argv, args.argl, &err);
    gms_args_free(&args);
    errno = err;
    return reply;
}

static int VM_Replicate(void *ctx, const char *cmdname, const char *fmt, ...) {
    GmsArgs args;
    va_list ap;
    va_start(ap, fmt);
    int rc = gms_args_collect(&args, fmt, ap);
    va_end(ap);
    if (rc != 0) return 1;
    int result = gms_host.replicate(ctx, cmdname, args.flags, args.argc, args.argv, args.argl);
    gms_args_free(&args);
    return result;
}

static void VM_EmitAOF(void *io, const char *cmdname, const char *fmt, ...) {
    GmsArgs args;
    va_list ap;
    va_start(ap, fmt);
    int rc = gms_args_collect(&args, fmt, ap);
    va_end(ap);
    if (rc != 0) return;
    gms_host.emit_aof(io, cmdname, args.argc, args.argv, args.argl);
    gms_args_free(&args);
}

/* ------------------------------------------------------------------ hashes */

#define GMS_HASH_CFIELDS (1 << 2)
#define GMS_HASH_EXISTS (1 << 3)
#define GMS_HASH_DELETE ((GmsString *)(long)1)

static int VM_HashSet(void *key, int flags, ...) {
    const void *stack_fields[16], *stack_vals[16];
    size_t stack_fieldl[16], stack_vall[16];
    const void **fields = stack_fields, **vals = stack_vals;
    size_t *fieldl = stack_fieldl, *vall = stack_vall;
    int count = 0, capacity = 16;

    va_list ap;
    va_start(ap, flags);
    while (1) {
        const void *field;
        size_t flen;
        if (flags & GMS_HASH_CFIELDS) {
            const char *f = va_arg(ap, const char *);
            if (f == NULL) break;
            field = f;
            flen = strlen(f);
        } else {
            const GmsString *f = va_arg(ap, const GmsString *);
            if (f == NULL) break;
            field = f->ptr;
            flen = f->len;
        }
        const GmsString *value = va_arg(ap, const GmsString *);

        if (count == capacity) {
            int newcap = capacity * 2;
            const void **nf = VM_Alloc(sizeof(void *) * (size_t)newcap), **nv = VM_Alloc(sizeof(void *) * (size_t)newcap);
            size_t *nfl = VM_Alloc(sizeof(size_t) * (size_t)newcap), *nvl = VM_Alloc(sizeof(size_t) * (size_t)newcap);
            memcpy(nf, fields, sizeof(void *) * (size_t)count);
            memcpy(nv, vals, sizeof(void *) * (size_t)count);
            memcpy(nfl, fieldl, sizeof(size_t) * (size_t)count);
            memcpy(nvl, vall, sizeof(size_t) * (size_t)count);
            if (fields != stack_fields) { free((void *)fields); free((void *)vals); free(fieldl); free(vall); }
            fields = nf; vals = nv; fieldl = nfl; vall = nvl;
            capacity = newcap;
        }

        fields[count] = field;
        fieldl[count] = flen;
        if (value == GMS_HASH_DELETE) {
            vals[count] = NULL;   /* NULL value pointer: delete the field */
            vall[count] = 0;
        } else {
            vals[count] = value ? value->ptr : "";
            vall[count] = value ? value->len : 0;
        }
        count++;
    }
    va_end(ap);

    /* The host reports the errno Valkey documents for a zero result (ENOENT, ENOTSUP, EBADF); it is set here,
     * after the call into managed code has returned. */
    int err = 0;
    int result = gms_host.hash_set(key, flags, count, fields, fieldl, vals, vall, &err);
    if (fields != stack_fields) { free((void *)fields); free((void *)vals); free(fieldl); free(vall); }
    if (result == 0) errno = err;
    return result;
}

static int VM_HashGet(void *key, int flags, ...) {
    int result = 0;
    va_list ap;
    va_start(ap, flags);
    while (1) {
        const void *field;
        size_t flen;
        if (flags & GMS_HASH_CFIELDS) {
            const char *f = va_arg(ap, const char *);
            if (f == NULL) break;
            field = f;
            flen = strlen(f);
        } else {
            const GmsString *f = va_arg(ap, const GmsString *);
            if (f == NULL) break;
            field = f->ptr;
            flen = f->len;
        }
        /* With EXISTS the output is an int*, otherwise a ValkeyModuleString**; the host tells them apart by flags. */
        void *out = va_arg(ap, void *);
        if (result == 0) result = gms_host.hash_get(key, flags, field, flen, out);
    }
    va_end(ap);
    return result;
}

/* ------------------------------------------------------------------ long double */

static int VM_ReplyWithLongDouble(void *ctx, long double d) { return gms_host.reply_double(ctx, (double)d); }
static void *VM_CreateStringFromLongDouble(void *ctx, long double ld, int humanfriendly) {
    (void)humanfriendly;
    return gms_host.create_string_from_double(ctx, (double)ld);
}
static int VM_StringToLongDouble(const void *str, long double *ld) {
    double d;
    int result = gms_host.string_to_double(str, &d);
    if (result == 0 && ld) *ld = (long double)d;
    return result;
}
static void VM_SaveLongDouble(void *io, long double value) { gms_host.save_double(io, (double)value); }
static long double VM_LoadLongDouble(void *io) { return (long double)gms_host.load_double(io); }

/* ------------------------------------------------------------------ registry */

typedef struct GmsApi {
    const char *name;
    void *func;
} GmsApi;

static const GmsApi gms_apis[] = {
    {"Alloc", VM_Alloc},
    {"TryAlloc", VM_TryAlloc},
    {"Calloc", VM_Calloc},
    {"TryCalloc", VM_TryCalloc},
    {"Realloc", VM_Realloc},
    {"TryRealloc", VM_TryRealloc},
    {"Free", VM_Free},
    {"Strdup", VM_Strdup},
    {"MallocSize", VM_MallocSize},
    {"MallocUsableSize", VM_MallocUsableSize},
    {"StringPtrLen", VM_StringPtrLen},
    {"Log", VM_Log},
    {"LogIOError", VM_LogIOError},
    {"ReplyWithErrorFormat", VM_ReplyWithErrorFormat},
    {"ReplyWithCustomErrorFormat", VM_ReplyWithCustomErrorFormat},
    {"CreateStringPrintf", VM_CreateStringPrintf},
    {"Call", VM_Call},
    {"Replicate", VM_Replicate},
    {"EmitAOF", VM_EmitAOF},
    {"HashSet", VM_HashSet},
    {"HashGet", VM_HashGet},
    {"ReplyWithLongDouble", VM_ReplyWithLongDouble},
    {"CreateStringFromLongDouble", VM_CreateStringFromLongDouble},
    {"StringToLongDouble", VM_StringToLongDouble},
    {"SaveLongDouble", VM_SaveLongDouble},
    {"LoadLongDouble", VM_LoadLongDouble},
    {NULL, NULL},
};

/* Returns the shim's implementation of API 'name' (without the ValkeyModule_ prefix), or NULL. */
GMS_EXPORT void *gms_api(const char *name) {
    for (const GmsApi *api = gms_apis; api->name; api++) {
        if (strcmp(api->name, name) == 0) return api->func;
    }
    return NULL;
}

/* Generic stubs for API names that resolve but are not supported. Extra arguments are ignored by the C calling
 * convention; each returns a result Valkey itself can produce for the unsupported feature. */
static long gms_stub_zero(void) { return 0; }                              /* NULL, 0, or VALKEYMODULE_OK */
static long gms_stub_err(void) { errno = ENOTSUP; return 1; }              /* VALKEYMODULE_ERR */
static long gms_stub_null_enotsup(void) { errno = ENOTSUP; return 0; }     /* NULL with errno */
static long gms_stub_minus_one(void) { errno = ENOTSUP; return -1; }       /* e.g. Fork */
static double gms_stub_zero_double(void) { return 0.0; }

/* kind: 0 = returns 0/NULL, 1 = returns VALKEYMODULE_ERR, 2 = NULL with errno ENOTSUP, 3 = -1, 4 = 0.0 */
GMS_EXPORT void *gms_stub(int kind) {
    switch (kind) {
    case 1: return gms_stub_err;
    case 2: return gms_stub_null_enotsup;
    case 3: return gms_stub_minus_one;
    case 4: return gms_stub_zero_double;
    default: return gms_stub_zero;
    }
}

/* Lets the managed host set errno for the calling native code (e.g. after OpenKey fails with a busy key). */
GMS_EXPORT void gms_set_errno(int value) { errno = value; }

/* The path of the loaded image (shared object) that contains 'address', or NULL. Lets the host tell which module a
 * callback belongs to, for the API calls that carry no module context. */
GMS_EXPORT const char *gms_image_of(const void *address) {
    Dl_info info;
    if (address == NULL || dladdr(address, &info) == 0) return NULL;
    return info.dli_fname;
}

/* Canonical path of 'path' (symbolic links resolved) written to 'out' (capacity 'cap', NUL-terminated).
 * Returns 0, or -1 with errno. */
GMS_EXPORT int gms_realpath(const char *path, char *out, size_t cap) {
    char *resolved = realpath(path, NULL);
    if (resolved == NULL) return -1;
    size_t len = strlen(resolved);
    if (len + 1 > cap) {
        free(resolved);
        errno = ENAMETOOLONG;
        return -1;
    }
    memcpy(out, resolved, len + 1);
    free(resolved);
    return 0;
}

/* Owner, permission bits and kind of 'path' (links not followed). kind: 1 regular file, 2 directory, 3 symbolic
 * link, 0 other. Returns 0, or -1 with errno. */
GMS_EXPORT int gms_stat(const char *path, uint32_t *uid, uint32_t *mode, int32_t *kind, uint64_t *device, uint64_t *inode) {
    struct stat st;
    if (lstat(path, &st) != 0) return -1;
    *uid = (uint32_t)st.st_uid;
    *mode = (uint32_t)(st.st_mode & 07777);
    *kind = S_ISREG(st.st_mode) ? 1 : S_ISDIR(st.st_mode) ? 2 : S_ISLNK(st.st_mode) ? 3 : 0;
    *device = (uint64_t)st.st_dev;
    *inode = (uint64_t)st.st_ino;
    return 0;
}

GMS_EXPORT uint32_t gms_geteuid(void) { return (uint32_t)geteuid(); }

/* The host's file descriptor event loop (ValkeyModule_EventLoopAdd): poll(), and a descriptor that wakes it. */
GMS_EXPORT int gms_poll(void *fds, size_t count, int timeout_ms) { return poll((struct pollfd *)fds, (nfds_t)count, timeout_ms); }

GMS_EXPORT int gms_wake_create(void) { return eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC); }

GMS_EXPORT void gms_wake_signal(int fd) {
    uint64_t one = 1;
    ssize_t ignored = write(fd, &one, sizeof(one));
    (void)ignored;
}

GMS_EXPORT void gms_wake_drain(int fd) {
    uint64_t value;
    ssize_t ignored = read(fd, &value, sizeof(value));
    (void)ignored;
}

/* ABI version of this shim, checked by the managed host at load. */
GMS_EXPORT int gms_abi_version(void) { return 4; }
