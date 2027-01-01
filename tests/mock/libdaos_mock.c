// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Stand-in for libdaos.so.2, used by tests/dlopen_mock.rs. It exports
// daos_init, daos_fini and (unless NO_REINIT) daos_reinit, the pool and
// container connect calls, plus the test controls shared with libdfs_mock.so:
// call counters, a call trace, fault injection, delays, a handle table, and a
// model of libdaos's per-thread private event.
//
// Handles: cookies from one counter, with a base per kind (pool 0x1000...,
// container 0x2000...). A call with an unknown or closed cookie returns
// -DER_NO_HDL. daos_cont_close returns -DER_BUSY while the container is
// mounted or has open objects, daos_pool_disconnect while the pool has open
// containers, so release-order mistakes fail.
//
// Names: pool "missing" and containers whose name starts with "missing" do
// not exist (-DER_NONEXIST); containers whose name starts with "plain" exist
// but are not POSIX containers. A name that is neither a created label nor
// the UUID string of a created container exists implicitly from its first
// open until it is destroyed.
//
// Property lists: daos_prop_alloc tags its allocations; daos_prop_free and
// daos_cont_query abort on a list that did not come from daos_prop_alloc.
//
// Build variants: -DNO_REINIT drops daos_reinit; -DNO_V2_NAMES exports only
// the plain names (daos_pool_connect, daos_cont_open) instead of the *2 names;
// -DNO_EQ drops the seven event queue functions.
//
// Event queues: daos_eq_create, _destroy, _poll, _query and daos_event_init,
// _fini, _test, with the return codes of the library. A call made with an
// event (mock_event_submit) is checked when it is made and runs when it
// completes, so its arguments, its buffer and the event are read and
// written then: memory freed too early is touched after its free. When a
// running event completes is set by mock_eq_mode: when a thread makes
// progress for its queue (inside daos_eq_poll, or inside daos_event_test of
// any event of the queue), inside the submitting call, or on a thread of
// the mock after mock_eq_delay milliseconds. A use the library would assert
// on or that would corrupt its memory aborts with a line on stderr that
// names the rule.
//
// The event model: daos_init with a zero count creates a new network context
// (generation++); daos_fini with the last reference destroys it. Every thread
// remembers the generation of its first DFS call, as libdaos keeps a
// thread-local "event initialised" flag that fini clears only on the calling
// thread. A thread whose remembered generation is not the live one gets EIO:
// that is what a finalised and re-initialised libdaos would do to it.
//
// Environment: like libdaos 2.8, the first daos_init applies the client
// variables the servers would supply (mock_set_client_env) without
// overwriting, then reads CRT_MRC_ENABLE with the number rule of libdaos and,
// for a zero request, sets FI_MR_CACHE_MAX_COUNT=0 and UCX_RCACHE_ENABLE=n.
//
// Objects: every class is treated like one without erasure code, except that the
// listings take their anchors as for the class. Two transactions are never in
// conflict. The cells of an array are kept under one dkey of its object, and the
// sizes apart from it, so object calls do not find them where the servers have them.
//
// This mock checks calls and error paths only. Layouts are checked by the
// ABI probe (tools/abi-probe) against the real headers.

#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define MAX_OPS 64
#define TRACE_MAX (1 << 20)

struct op_state {
	char     name[32];
	unsigned long calls;
	int      fail_rc;
	unsigned fail_skip;
	unsigned fail_times;
	unsigned delay_ms;
	int      hold;
	int      held;
};

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static struct op_state ops[MAX_OPS];
static int             nops;
static char            trace[TRACE_MAX];
static size_t          trace_len;
static int             init_count;
static int             inside; /* threads in mock_enter */
static unsigned        generation;
static int             context_alive;
static __thread unsigned thread_generation;

static struct op_state *
op_get(const char *name)
{
	for (int i = 0; i < nops; i++)
		if (strcmp(ops[i].name, name) == 0)
			return &ops[i];
	if (nops == MAX_OPS)
		abort();
	snprintf(ops[nops].name, sizeof(ops[nops].name), "%s", name);
	return &ops[nops++];
}

/*
 * Count and trace a call; return 1 and set *rc when a fault is injected.
 * Otherwise *rc is set to 0, so callers may return it on their success path.
 */
int
mock_enter(const char *name, int *rc)
{
	unsigned delay;
	int      injected = 0;

	*rc = 0;
	pthread_mutex_lock(&lock);
	struct op_state *s = op_get(name);
	s->calls++;
	inside++;
	size_t n = strlen(name);
	if (trace_len + n + 2 < TRACE_MAX) {
		memcpy(trace + trace_len, name, n);
		trace_len += n;
		trace[trace_len++] = '\n';
		trace[trace_len] = 0;
	}
	delay = s->delay_ms;
	if (s->fail_times > 0) {
		if (s->fail_skip > 0) {
			s->fail_skip--;
		} else {
			s->fail_times--;
			*rc      = s->fail_rc;
			injected = 1;
		}
	}
	int hold = s->hold;
	if (hold)
		s->held = 1;
	pthread_mutex_unlock(&lock);
	if (delay)
		usleep(delay * 1000);
	/* Held: wait until the test releases the hold. */
	while (hold) {
		usleep(1000);
		pthread_mutex_lock(&lock);
		hold = s->hold;
		if (!hold)
			s->held = 0;
		pthread_mutex_unlock(&lock);
	}
	pthread_mutex_lock(&lock);
	inside--;
	pthread_mutex_unlock(&lock);
	return injected;
}

/*
 * What the end of the process finds: when RUST_DAOS_MOCK_END names a file, the
 * destructor writes the number of threads inside a call and of events that are
 * not finalised to it.
 */
#ifdef NO_EQ
#define END_EVENTS 0L
#else
long mock_live_events(void);
#define END_EVENTS mock_live_events()
#endif

__attribute__((destructor)) static void
mock_end(void)
{
	const char *path = getenv("RUST_DAOS_MOCK_END");
	FILE       *f    = path ? fopen(path, "w") : NULL;
	int         n;

	if (f == NULL)
		return;
	pthread_mutex_lock(&lock);
	n = inside;
	pthread_mutex_unlock(&lock);
	fprintf(f, "%d %ld", n, END_EVENTS);
	fclose(f);
}

void
mock_set_fail(const char *name, int rc, unsigned skip, unsigned times)
{
	pthread_mutex_lock(&lock);
	struct op_state *s = op_get(name);
	s->fail_rc    = rc;
	s->fail_skip  = skip;
	s->fail_times = times;
	pthread_mutex_unlock(&lock);
}

void
mock_set_delay(const char *name, unsigned ms)
{
	pthread_mutex_lock(&lock);
	op_get(name)->delay_ms = ms;
	pthread_mutex_unlock(&lock);
}

/* Hold the next calls of `name` inside the mock until the hold is lifted. */
void
mock_set_hold(const char *name, int on)
{
	pthread_mutex_lock(&lock);
	op_get(name)->hold = on;
	pthread_mutex_unlock(&lock);
}

/* 1 while a call of `name` waits in a hold. */
int
mock_held(const char *name)
{
	pthread_mutex_lock(&lock);
	int held = op_get(name)->held;
	pthread_mutex_unlock(&lock);
	return held;
}

/*
 * Client variables that daos_init applies, like those the servers supply.
 * Names and values are owned copies of any length.
 */
#define MAX_CLIENT_ENV 8
static char *client_env_name[MAX_CLIENT_ENV];
static char *client_env_value[MAX_CLIENT_ENV];
static int   n_client_env;

void
mock_set_client_env(const char *name, const char *value)
{
	char *value_copy = strdup(value);
	char *name_copy  = NULL;
	int   i;

	if (value_copy == NULL)
		abort();
	pthread_mutex_lock(&lock);
	for (i = 0; i < n_client_env; i++)
		if (strcmp(client_env_name[i], name) == 0)
			break;
	if (i == n_client_env) {
		if (n_client_env == MAX_CLIENT_ENV)
			abort();
		name_copy = strdup(name);
		if (name_copy == NULL)
			abort();
		client_env_name[i] = name_copy;
		n_client_env++;
	}
	free(client_env_value[i]);
	client_env_value[i] = value_copy;
	pthread_mutex_unlock(&lock);
}

/*
 * A CRT_MRC_ENABLE value read the way libdaos reads an unsigned variable:
 * strtoull in base 10 over the whole string (leading white space and one sign
 * allowed), then a 32-bit range check that accepts a minus sign (the value
 * wraps, so it is never 0 in range) and rejects -0. A plain strtoull is not
 * enough: it returns 0 for "-0". Returns -1 for a rejected value, 0 for zero,
 * 1 for a non-zero value.
 */
static int
mrc_request(const char *s)
{
	const char         *p;
	char               *end;
	unsigned long long  v;
	unsigned long long  m;

	errno = 0;
	v     = strtoull(s, &end, 10);
	if (errno != 0 || end == s || *end != '\0')
		return -1;
	for (p = s; *p != '-' && (*p < '0' || *p > '9'); p++)
		;
	if (*p == '-') {
		m = 0ULL - v;
		if (m == 0 || m > 0xffffffffULL)
			return -1;
		return 1;
	}
	if (v > 0xffffffffULL)
		return -1;
	return v != 0;
}

unsigned long
mock_calls(const char *name)
{
	unsigned long n;

	pthread_mutex_lock(&lock);
	n = op_get(name)->calls;
	pthread_mutex_unlock(&lock);
	return n;
}

/*
 * Partial failures: the next call of a data function handles only the leading
 * bytes of its request and returns rc. For dfs_read, dfs_write,
 * daos_array_read and daos_array_write.
 */
#define PARTIAL_MAX 4
static struct {
	char     name[32];
	uint64_t bytes;
	int      rc;
	int      set;
} partials[PARTIAL_MAX];

void
mock_partial_next(const char *name, uint64_t bytes, int rc)
{
	int slot = -1;

	pthread_mutex_lock(&lock);
	/* One pending failure per function: a new one replaces it. */
	for (int i = 0; i < PARTIAL_MAX && slot < 0; i++)
		if (partials[i].set && !strcmp(partials[i].name, name))
			slot = i;
	for (int i = 0; i < PARTIAL_MAX && slot < 0; i++)
		if (!partials[i].set)
			slot = i;
	if (slot >= 0) {
		snprintf(partials[slot].name, sizeof(partials[slot].name), "%s", name);
		partials[slot].bytes = bytes;
		partials[slot].rc    = rc;
		partials[slot].set   = 1;
	}
	pthread_mutex_unlock(&lock);
}

/* Take the pending partial failure of `name`; 1 when there was one. With
 * the lock of this file held. */
static int
partial_take_locked(const char *name, uint64_t *bytes, int *rc)
{
	for (int i = 0; i < PARTIAL_MAX; i++) {
		if (!partials[i].set || strcmp(partials[i].name, name))
			continue;
		*bytes          = partials[i].bytes;
		*rc             = partials[i].rc;
		partials[i].set = 0;
		return 1;
	}
	return 0;
}

/* The same for a caller that holds no lock of this file (libdfs_mock). */
int
mock_partial_take(const char *name, uint64_t *bytes, int *rc)
{
	int found;

	pthread_mutex_lock(&lock);
	found = partial_take_locked(name, bytes, rc);
	pthread_mutex_unlock(&lock);
	return found;
}

/* Copy the call trace ("name\n" per call) into buf; returns its length. */
size_t
mock_trace(char *buf, size_t len)
{
	size_t n;

	pthread_mutex_lock(&lock);
	n = trace_len < len ? trace_len : len;
	memcpy(buf, trace, n);
	pthread_mutex_unlock(&lock);
	return n;
}

/* Called by every libdfs_mock call that would use the thread's private event. */
int
mock_thread_event_check(void)
{
	int rc = 0;

	pthread_mutex_lock(&lock);
	if (!context_alive)
		rc = EIO;
	else if (thread_generation == 0)
		thread_generation = generation;
	else if (thread_generation != generation)
		rc = EIO;
	pthread_mutex_unlock(&lock);
	return rc;
}

int
mock_daos_initialized(void)
{
	int alive;

	pthread_mutex_lock(&lock);
	alive = context_alive;
	pthread_mutex_unlock(&lock);
	return alive;
}

int
daos_init(void)
{
	int rc;

	if (mock_enter("daos_init", &rc))
		return rc;
	pthread_mutex_lock(&lock);
	if (init_count++ == 0) {
		const char *mrc;
		int         i;

		generation++;
		context_alive = 1;
		/*
		 * Like libdaos 2.6.5 and 2.8: server-supplied variables fill
		 * unset names, then a zero request turns the provider caches
		 * off through these two variables.
		 */
		for (i = 0; i < n_client_env; i++)
			setenv(client_env_name[i], client_env_value[i], 0);
		mrc = getenv("CRT_MRC_ENABLE");
		if (mrc != NULL && mrc_request(mrc) == 0) {
			setenv("FI_MR_CACHE_MAX_COUNT", "0", 1);
			setenv("UCX_RCACHE_ENABLE", "n", 1);
		}
	}
	pthread_mutex_unlock(&lock);
	return 0;
}

int
daos_fini(void)
{
	int rc;

	if (mock_enter("daos_fini", &rc))
		return rc;
	pthread_mutex_lock(&lock);
	if (init_count > 0 && --init_count == 0) {
		context_alive = 0;
		/* Clears only the calling thread's flag, like libdaos. */
		thread_generation = 0;
	}
	pthread_mutex_unlock(&lock);
	return 0;
}

#ifndef NO_REINIT
int
daos_reinit(void)
{
	int rc;

	if (mock_enter("daos_reinit", &rc))
		return rc;
	return 0;
}
#endif

/* ------------------------------------------------------------------------ */
/* Handles and containers */

typedef struct {
	uint64_t cookie;
} daos_handle_t;
typedef unsigned char uuid_t[16];

struct daos_prop_entry {
	uint32_t dpe_type;
	uint16_t dpe_flags;
	uint16_t dpe_reserv;
	uint64_t dpe_val;
};
typedef struct {
	uint32_t                dpp_nr;
	uint32_t                dpp_reserv;
	struct daos_prop_entry *dpp_entries;
} daos_prop_t;
typedef struct {
	uint64_t epr_lo;
	uint64_t epr_hi;
} daos_epoch_range_t;
struct daos_space {
	uint64_t s_total[2];
	uint64_t s_free[2];
};
typedef struct {
	unsigned char pi_uuid[16];
	uint32_t      pi_ntargets, pi_nnodes, pi_ndisabled, pi_map_ver, pi_leader;
	uint64_t      pi_bits;
	struct {
		struct daos_space ps_space;
		uint64_t          ps_free_min[2], ps_free_max[2], ps_free_mean[2];
		uint32_t          ps_ntargets, ps_padding;
	} pi_space;
	struct {
		uint32_t rs_version, rs_seconds;
		int32_t  rs_errno, rs_state, rs_reserved, rs_fail_rank;
		uint64_t rs_toberb_obj_nr, rs_obj_nr, rs_rec_nr, rs_size;
	} pi_rebuild_st;
} daos_pool_info_t;
typedef struct {
	void  *iov_buf;
	size_t iov_buf_len;
	size_t iov_len;
} d_iov_t;
typedef struct {
	uint32_t          ta_reserved;
	int32_t           ta_state;
	int32_t           ta_perf;
	uint32_t          ta_pad;
	struct daos_space ta_space;
} daos_target_info_t;
typedef struct {
	unsigned char ci_uuid[16];
	uint64_t      ci_lsnapshot;
	uint32_t      ci_nhandles, ci_nsnapshots;
	uint64_t      ci_md_otime, ci_md_mtime;
} daos_cont_info_t;
struct daos_pool_cont_info {
	unsigned char pci_uuid[16];
	char          pci_label[128];
};

#define DER_NO_PERM  1001
#define DER_NO_HDL   1002
#define DER_INVAL    1003
#define DER_EXIST    1004
#define DER_NOMEM    1009
#define DER_NONEXIST 1005
#define DER_NOSYS    1010
#define DER_BUSY     1012
#define DER_TRUNC    1016
#define DER_IO       2001

#define DAOS_PC_RW  2u
#define DAOS_COO_RW 2u

#define PROP_LABEL       4097
#define PROP_LAYOUT_TYPE 4098
#define PROP_REDUN_FAC   4103
#define PROP_OWNER       4109
#define PROP_ROOTS       4113
#define PROP_STATUS      4114

#define POOL_BASE   0x1000000000ull
#define CONT_BASE   0x2000000000ull
#define MAX_HANDLES 4096
#define MAX_CONTS   256
#define MAX_PROPS   16
#define MAX_SNAPS   64
#define DFS_ATTR_MAX 192

enum hkind { H_FREE = 0, H_POOL, H_CONT };

struct handle {
	enum hkind kind;
	uint64_t   cookie;
	uint64_t   parent; /* pool cookie of a container handle */
	int        cont;   /* index of the container */
	int        rw;
	long       users; /* containers of a pool; mounts and objects of a container */
};

struct container {
	int           used;
	unsigned char uuid[16];
	char          label[128];
	int           posix;
	long          handles;
	int           nprops;
	uint32_t      ptype[MAX_PROPS];
	uint64_t      pval[MAX_PROPS];
	int           nsnap;
	uint64_t      snaps[MAX_SNAPS];
	/* The dfs_attr_t libdfs_mock keeps with a POSIX container. */
	unsigned char dfs_attr[DFS_ATTR_MAX];
};

static struct handle    handles[MAX_HANDLES];
static struct container conts[MAX_CONTS];
/* The labels of destroyed containers that have not been created again. */
static char (*destroyed)[128];
static int              ndestroyed, cap_destroyed;
static uint64_t         next_cookie = 1;
static uint64_t         next_uuid   = 1;
static uint64_t         next_epoch  = 1000;
static void            *prop_lists[256];
static long             live_props;

static struct handle *
h_find(uint64_t cookie, enum hkind kind)
{
	for (int i = 0; i < MAX_HANDLES; i++)
		if (handles[i].kind == kind && handles[i].cookie == cookie)
			return &handles[i];
	return NULL;
}

/* As h_find, for a container handle in a call that goes to the servers: they do not
 * know the handles of a container that was destroyed. */
static struct handle *
c_live(uint64_t cookie)
{
	struct handle *c = h_find(cookie, H_CONT);

	return c && conts[c->cont].used ? c : NULL;
}

/* What a call about the container returns when c_live finds none. The servers look for
 * the container first. Calls with data return -DER_NO_HDL. */
static int
c_gone(uint64_t cookie)
{
	return h_find(cookie, H_CONT) ? -DER_NONEXIST : -DER_NO_HDL;
}

static struct handle *
h_new(enum hkind kind, uint64_t base)
{
	for (int i = 0; i < MAX_HANDLES; i++)
		if (handles[i].kind == H_FREE) {
			memset(&handles[i], 0, sizeof(handles[i]));
			handles[i].kind   = kind;
			handles[i].cookie = base + next_cookie++;
			return &handles[i];
		}
	abort();
}

static int
parse_uuid(const char *s, unsigned char out[16])
{
	int n = 0;

	if (strlen(s) != 36)
		return 0;
	for (int i = 0; i < 36;) {
		if (i == 8 || i == 13 || i == 18 || i == 23) {
			if (s[i] != '-')
				return 0;
			i++;
			continue;
		}
		unsigned v;
		if (sscanf(s + i, "%2x", &v) != 1)
			return 0;
		out[n++] = (unsigned char)v;
		i += 2;
	}
	return 1;
}

static int
c_find(const char *name)
{
	unsigned char u[16];
	int           is_uuid = parse_uuid(name, u);

	for (int i = 0; i < MAX_CONTS; i++) {
		if (!conts[i].used)
			continue;
		if (is_uuid ? memcmp(conts[i].uuid, u, 16) == 0 : strcmp(conts[i].label, name) == 0)
			return i;
	}
	return -1;
}

static int txs_in(int cont);

/* Whether a handle is left that was opened in the container of this slot. After a
 * destroy with force the slot is not used again as long as this is so: a call with the
 * old handle would go to the new container. */
static int
c_held(int cont)
{
	for (int i = 0; i < MAX_HANDLES; i++)
		if (handles[i].kind == H_CONT && handles[i].cont == cont)
			return 1;
	return txs_in(cont);
}

static int
c_new(const char *label, int posix)
{
	for (int i = 0; i < MAX_CONTS; i++)
		if (!conts[i].used && !c_held(i)) {
			memset(&conts[i], 0, sizeof(conts[i]));
			conts[i].used = 1;
			snprintf(conts[i].label, sizeof(conts[i].label), "%s", label ? label : "");
			conts[i].posix = posix;
			memcpy(conts[i].uuid, "memcont-", 8);
			uint64_t n = next_uuid++;
			for (int b = 0; b < 8; b++)
				conts[i].uuid[15 - b] = (unsigned char)(n >> (8 * b));
			for (int d = 0; label && d < ndestroyed; d++)
				if (strcmp(destroyed[d], label) == 0) {
					ndestroyed--;
					memmove(destroyed[d], destroyed[ndestroyed], 128);
					break;
				}
			return i;
		}
	abort();
}

/* Resolve a container name; -1 with *rc set when it does not exist. */
static int
c_resolve(const char *name, int *rc)
{
	unsigned char u[16];
	int           i = c_find(name);

	if (i >= 0)
		return i;
	if (strncmp(name, "missing", 7) == 0 || parse_uuid(name, u)) {
		*rc = -DER_NONEXIST;
		return -1;
	}
	for (int d = 0; d < ndestroyed; d++)
		if (strcmp(destroyed[d], name) == 0) {
			*rc = -DER_NONEXIST;
			return -1;
		}
	return c_new(name, strncmp(name, "plain", 5) != 0);
}

/* Number of live handles of a kind (1 = pool, 2 = container). */
long
mock_live_handles(int kind)
{
	long n = 0;

	pthread_mutex_lock(&lock);
	for (int i = 0; i < MAX_HANDLES; i++)
		if ((int)handles[i].kind == kind)
			n++;
	pthread_mutex_unlock(&lock);
	return n;
}

/* Property lists from daos_prop_alloc not yet freed. */
long
mock_live_props(void)
{
	long n;

	pthread_mutex_lock(&lock);
	n = live_props;
	pthread_mutex_unlock(&lock);
	return n;
}

/* Number of existing containers. */
long
mock_containers(void)
{
	long n = 0;

	pthread_mutex_lock(&lock);
	for (int i = 0; i < MAX_CONTS; i++)
		n += conts[i].used;
	pthread_mutex_unlock(&lock);
	return n;
}

/*
 * For dfs_mount of libdfs_mock, in one step: check the handles and the container, copy the
 * `len` bytes of attributes that it was created with, and count the mount as a user of the
 * container handle. `refused` can return an errno for these attributes, the flags and
 * whether the handle can write. Returns 0 or an errno as dfs_mount does.
 */
int
mock_cont_mount(daos_handle_t poh, daos_handle_t coh, int flags, void *attr, size_t len,
		int (*refused)(const void *attr, int flags, int rw))
{
	int rc;

	if (len > DFS_ATTR_MAX)
		return EINVAL;
	pthread_mutex_lock(&lock);
	struct handle *c = h_find(coh.cookie, H_CONT);
	if (c == NULL || h_find(poh.cookie, H_POOL) == NULL || c->parent != poh.cookie) {
		rc = EINVAL;
	} else if (!conts[c->cont].used) {
		rc = ENOENT;
	} else if (!conts[c->cont].posix) {
		rc = EINVAL;
	} else {
		memcpy(attr, conts[c->cont].dfs_attr, len);
		rc = refused(attr, flags, c->rw);
		if (rc == 0)
			c->users++;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/* For dfs_umount of libdfs_mock, also when the container is gone. */
void
mock_cont_umount(daos_handle_t coh)
{
	pthread_mutex_lock(&lock);
	struct handle *c = h_find(coh.cookie, H_CONT);
	if (c != NULL)
		c->users--;
	pthread_mutex_unlock(&lock);
}

/* Thread event check for daos_* calls: a stale event is -DER_IO. */
static int
event_der(void)
{
	return mock_thread_event_check() ? -DER_IO : 0;
}

/*
 * Create a container (for daos_cont_create* and dfs_cont_create*). A POSIX
 * create must not carry layout, label or roots entries in its list.
 */
int
mock_cont_create(daos_handle_t poh, const char *label, daos_prop_t *prop, unsigned char *uuid,
		 int posix)
{
	int rc = 0;

	pthread_mutex_lock(&lock);
	struct handle *p = h_find(poh.cookie, H_POOL);
	if (p == NULL) {
		rc = -DER_NO_HDL;
	} else if (!p->rw) {
		rc = -DER_NO_PERM;
	} else if (label && (label[0] == 0 || strlen(label) > 127 || parse_uuid(label, (unsigned char[16]){0}))) {
		rc = -DER_INVAL;
	} else if (label && c_find(label) >= 0) {
		rc = -DER_EXIST;
	} else if (prop && prop->dpp_nr > MAX_PROPS) {
		rc = -DER_INVAL;
	} else {
		uint64_t layout = posix ? 1 : 0;
		for (uint32_t i = 0; prop && i < prop->dpp_nr; i++) {
			uint32_t t = prop->dpp_entries[i].dpe_type;
			if (posix && (t == PROP_LAYOUT_TYPE || t == PROP_LABEL || t == PROP_ROOTS))
				rc = -DER_INVAL;
			if (!posix && t == PROP_LAYOUT_TYPE)
				layout = prop->dpp_entries[i].dpe_val;
		}
		if (rc == 0) {
			int c = c_new(label, posix);
			for (uint32_t i = 0; prop && i < prop->dpp_nr; i++) {
				if (prop->dpp_entries[i].dpe_type == PROP_LAYOUT_TYPE)
					continue;
				conts[c].ptype[conts[c].nprops]  = prop->dpp_entries[i].dpe_type;
				conts[c].pval[conts[c].nprops++] = prop->dpp_entries[i].dpe_val;
			}
			conts[c].ptype[conts[c].nprops]  = PROP_LAYOUT_TYPE;
			conts[c].pval[conts[c].nprops++] = layout;
			if (uuid)
				memcpy(uuid, conts[c].uuid, 16);
		}
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/*
 * For libdfs_mock: keep `len` bytes of creation attributes with the container
 * `uuid`, for its mounts. A container that was not created through libdfs_mock
 * has all zero attributes.
 */
int
mock_cont_dfs_attr_store(const unsigned char *uuid, const void *attr, size_t len)
{
	int rc = EINVAL;

	if (len > DFS_ATTR_MAX)
		return EINVAL;
	pthread_mutex_lock(&lock);
	for (int i = 0; i < MAX_CONTS; i++)
		if (conts[i].used && memcmp(conts[i].uuid, uuid, 16) == 0) {
			memcpy(conts[i].dfs_attr, attr, len);
			rc = 0;
		}
	pthread_mutex_unlock(&lock);
	return rc;
}

#ifdef NO_V2_NAMES
#define POOL_CONNECT_NAME daos_pool_connect
#define CONT_OPEN_NAME    daos_cont_open
#define CONT_CREATE_NAME  daos_cont_create
#define CONT_DESTROY_NAME daos_cont_destroy
#else
#define POOL_CONNECT_NAME daos_pool_connect2
#define CONT_OPEN_NAME    daos_cont_open2
#define CONT_CREATE_NAME  daos_cont_create2
#define CONT_DESTROY_NAME daos_cont_destroy2
#endif

int
POOL_CONNECT_NAME(const char *pool, const char *sys, unsigned int flags, daos_handle_t *poh,
		  daos_pool_info_t *info, void *ev)
{
	int rc;

	(void)sys;
	if (mock_enter("daos_pool_connect", &rc))
		return rc;
	if ((rc = event_der()))
		return rc;
	if (!pool || !poh || ev != NULL)
		return -DER_INVAL;
	if (strcmp(pool, "missing") == 0)
		return -DER_NONEXIST;
	pthread_mutex_lock(&lock);
	struct handle *h = h_new(H_POOL, POOL_BASE);
	h->rw            = (flags & DAOS_PC_RW) != 0;
	poh->cookie      = h->cookie;
	if (info)
		memcpy(info->pi_uuid, "mock-pool-uuid\0\1", 16);
	pthread_mutex_unlock(&lock);
	return 0;
}

int
daos_pool_disconnect(daos_handle_t poh, void *ev)
{
	int rc;

	if (mock_enter("daos_pool_disconnect", &rc))
		return rc;
	if ((rc = event_der()))
		return rc;
	if (ev != NULL)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	struct handle *h = h_find(poh.cookie, H_POOL);
	if (h == NULL)
		rc = -DER_NO_HDL;
	else if (h->users > 0)
		rc = -DER_BUSY;
	else
		h->kind = H_FREE;
	pthread_mutex_unlock(&lock);
	return rc;
}

int
CONT_OPEN_NAME(daos_handle_t poh, const char *cont, unsigned int flags, daos_handle_t *coh,
	       daos_cont_info_t *info, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_open", &rc))
		return rc;
	if ((rc = event_der()))
		return rc;
	if (!cont || !coh || ev != NULL)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	struct handle *p = h_find(poh.cookie, H_POOL);
	int            ci;
	if (p == NULL) {
		rc = -DER_NO_HDL;
	} else if ((flags & DAOS_COO_RW) && !p->rw) {
		rc = -DER_NO_PERM;
	} else if ((ci = c_resolve(cont, &rc)) >= 0) {
		struct handle *c = h_new(H_CONT, CONT_BASE);
		c->parent        = poh.cookie;
		c->cont          = ci;
		c->rw            = (flags & DAOS_COO_RW) != 0;
		conts[ci].handles++;
		p->users++;
		coh->cookie = c->cookie;
		if (info)
			memcpy(info->ci_uuid, conts[ci].uuid, 16);
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

int
daos_cont_close(daos_handle_t coh, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_close", &rc))
		return rc;
	if ((rc = event_der()))
		return rc;
	if (ev != NULL)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	struct handle *c = h_find(coh.cookie, H_CONT);
	if (c == NULL) {
		rc = -DER_NO_HDL;
	} else if (c->users > 0) {
		rc = -DER_BUSY;
	} else {
		struct handle *p = h_find(c->parent, H_POOL);
		if (p)
			p->users--;
		if (conts[c->cont].used && conts[c->cont].handles > 0)
			conts[c->cont].handles--;
		c->kind = H_FREE;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

static uint32_t pool_map_version = 1; /* under the lock */

int
daos_pool_query(daos_handle_t poh, void *ranks, daos_pool_info_t *info, void *pool_prop, void *ev)
{
	int rc;

	if (mock_enter("daos_pool_query", &rc))
		return rc;
	if ((rc = event_der()))
		return rc;
	if (ranks || pool_prop || ev || !info)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	if (!h_find(poh.cookie, H_POOL)) {
		rc = -DER_NO_HDL;
	} else {
		memcpy(info->pi_uuid, "mock-pool-uuid\0\1", 16);
		info->pi_ntargets                     = 4;
		info->pi_nnodes                       = 1;
		info->pi_map_ver                      = pool_map_version;
		info->pi_space.ps_ntargets            = 4;
		info->pi_space.ps_space.s_total[1]    = 1ull << 34;
		info->pi_space.ps_space.s_free[1]     = 1ull << 33;
		info->pi_rebuild_st.rs_state          = 2;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/* The client gets a newer pool map, as after the loss of a target. */
void
mock_change_pool_map(void)
{
	pthread_mutex_lock(&lock);
	pool_map_version++;
	pthread_mutex_unlock(&lock);
}

/* A local call: nothing is asked of the servers. */
int
daos_pool_local2global(daos_handle_t poh, d_iov_t *glob)
{
	uint64_t bytes[2] = {poh.cookie};
	int      rc;

	if (mock_enter("daos_pool_local2global", &rc))
		return rc;
	if (!glob || (glob->iov_buf && (!glob->iov_buf_len || glob->iov_buf_len < glob->iov_len)))
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	bytes[1] = pool_map_version;
	if (!h_find(poh.cookie, H_POOL)) {
		rc = -DER_NO_HDL;
	} else if (!glob->iov_buf) {
		glob->iov_buf_len = sizeof(bytes);
	} else if (glob->iov_buf_len < sizeof(bytes)) {
		glob->iov_buf_len = sizeof(bytes);
		rc                = -DER_TRUNC;
	} else {
		glob->iov_len = sizeof(bytes);
		memcpy(glob->iov_buf, bytes, sizeof(bytes));
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

int
daos_pool_query_target(daos_handle_t poh, uint32_t tgt, uint32_t rank, daos_target_info_t *info,
		       void *ev)
{
	int rc;

	if (mock_enter("daos_pool_query_target", &rc))
		return rc;
	if (ev || !info)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	if (!h_find(poh.cookie, H_POOL))
		rc = -DER_NO_HDL;
	else if (tgt >= 4 || rank != 0)
		rc = -DER_NONEXIST;
	else
		info->ta_state = 4;
	pthread_mutex_unlock(&lock);
	return rc;
}

int
daos_pool_list_cont(daos_handle_t poh, uint64_t *ncont, struct daos_pool_cont_info *cbuf, void *ev)
{
	int rc;

	if (mock_enter("daos_pool_list_cont", &rc))
		return rc;
	if (ev || !ncont)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	if (!h_find(poh.cookie, H_POOL)) {
		rc = -DER_NO_HDL;
	} else {
		uint64_t n = 0, cap = *ncont;
		for (int i = 0; i < MAX_CONTS; i++) {
			if (!conts[i].used)
				continue;
			if (cbuf && n < cap) {
				memcpy(cbuf[n].pci_uuid, conts[i].uuid, 16);
				snprintf(cbuf[n].pci_label, 128, "%s", conts[i].label);
			}
			n++;
		}
		*ncont = n;
		if (cbuf && n > cap)
			rc = -DER_TRUNC;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

int
CONT_CREATE_NAME(daos_handle_t poh, unsigned char *uuid, daos_prop_t *prop, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_create", &rc))
		return rc;
	if (ev || !uuid)
		return -DER_INVAL;
	return mock_cont_create(poh, NULL, prop, uuid, 0);
}

int
daos_cont_create_with_label(daos_handle_t poh, const char *label, daos_prop_t *prop,
			    unsigned char *uuid, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_create_with_label", &rc))
		return rc;
	if (ev || !label)
		return -DER_INVAL;
	return mock_cont_create(poh, label, prop, uuid, 0);
}

static void objs_forget(int cont);

int
CONT_DESTROY_NAME(daos_handle_t poh, const char *cont, int force, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_destroy", &rc))
		return rc;
	if (ev || !cont)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	int i = c_find(cont);
	if (!h_find(poh.cookie, H_POOL)) {
		rc = -DER_NO_HDL;
	} else if (i < 0) {
		rc = -DER_NONEXIST;
	} else if (conts[i].handles > 0 && !force) {
		rc = -DER_BUSY;
	} else {
		if (conts[i].label[0]) {
			if (ndestroyed == cap_destroyed) {
				cap_destroyed = cap_destroyed ? 2 * cap_destroyed : 64;
				destroyed     = realloc(destroyed, cap_destroyed * sizeof(*destroyed));
				if (!destroyed)
					abort();
			}
			memcpy(destroyed[ndestroyed++], conts[i].label, 128);
		}
		conts[i].used = 0;
		objs_forget(i);
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

static int
prop_known(void *p)
{
	for (int i = 0; i < 256; i++)
		if (prop_lists[i] == p)
			return i;
	return -1;
}

daos_prop_t *
daos_prop_alloc(uint32_t nr)
{
	int rc;

	if (mock_enter("daos_prop_alloc", &rc))
		return NULL;
	daos_prop_t *p = calloc(1, sizeof(*p));
	if (nr) {
		p->dpp_nr      = nr;
		p->dpp_entries = calloc(nr, sizeof(*p->dpp_entries));
	}
	pthread_mutex_lock(&lock);
	for (int i = 0; i < 256; i++)
		if (prop_lists[i] == NULL) {
			prop_lists[i] = p;
			live_props++;
			break;
		}
	pthread_mutex_unlock(&lock);
	return p;
}

void
daos_prop_free(daos_prop_t *p)
{
	int rc, i;

	if (mock_enter("daos_prop_free", &rc) || p == NULL)
		return;
	pthread_mutex_lock(&lock);
	i = prop_known(p);
	if (i < 0) {
		fprintf(stderr, "daos_prop_free: foreign property list %p\n", (void *)p);
		abort();
	}
	prop_lists[i] = NULL;
	live_props--;
	pthread_mutex_unlock(&lock);
	for (uint32_t k = 0; k < p->dpp_nr; k++) {
		uint32_t t = p->dpp_entries[k].dpe_type;
		if (t == PROP_LABEL || t == PROP_OWNER)
			free((void *)(uintptr_t)p->dpp_entries[k].dpe_val);
	}
	free(p->dpp_entries);
	free(p);
}

int
daos_cont_query(daos_handle_t coh, daos_cont_info_t *info, daos_prop_t *prop, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_query", &rc))
		return rc;
	if ((rc = event_der()))
		return rc;
	if (ev)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	struct handle *c = c_live(coh.cookie);
	if (!c) {
		int rc = c_gone(coh.cookie);

		pthread_mutex_unlock(&lock);
		return rc;
	}
	if (prop && prop_known(prop) < 0) {
		fprintf(stderr, "daos_cont_query: property list not from daos_prop_alloc\n");
		abort();
	}
	struct container *ct = &conts[c->cont];
	if (info) {
		memcpy(info->ci_uuid, ct->uuid, 16);
		info->ci_nhandles   = (uint32_t)ct->handles;
		info->ci_nsnapshots = (uint32_t)ct->nsnap;
		info->ci_lsnapshot  = ct->nsnap ? ct->snaps[ct->nsnap - 1] : 0;
	}
	if (prop && prop->dpp_nr == 0) {
		int n            = ct->nprops + 3;
		prop->dpp_entries = calloc((size_t)n, sizeof(*prop->dpp_entries));
		prop->dpp_nr      = (uint32_t)n;
		prop->dpp_entries[0].dpe_type = PROP_LABEL;
		prop->dpp_entries[0].dpe_val  = (uint64_t)(uintptr_t)strdup(ct->label);
		prop->dpp_entries[1].dpe_type = PROP_OWNER;
		prop->dpp_entries[1].dpe_val  = (uint64_t)(uintptr_t)strdup("mock@");
		prop->dpp_entries[2].dpe_type = PROP_STATUS;
		for (int i = 0; i < ct->nprops; i++) {
			prop->dpp_entries[3 + i].dpe_type = ct->ptype[i];
			prop->dpp_entries[3 + i].dpe_val  = ct->pval[i];
		}
	}
	pthread_mutex_unlock(&lock);
	return 0;
}

int
daos_cont_create_snap(daos_handle_t coh, uint64_t *epoch, char *name, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_create_snap", &rc))
		return rc;
	if (ev)
		return -DER_INVAL;
	if (name)
		return -DER_NOSYS;
	pthread_mutex_lock(&lock);
	struct handle *c = c_live(coh.cookie);
	if (!c) {
		rc = c_gone(coh.cookie);
	} else if (conts[c->cont].nsnap == MAX_SNAPS) {
		rc = -DER_INVAL;
	} else {
		next_epoch += 1000;
		conts[c->cont].snaps[conts[c->cont].nsnap++] = next_epoch;
		if (epoch)
			*epoch = next_epoch;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

int
daos_cont_list_snap(daos_handle_t coh, int *nr, uint64_t *epochs, char **names, void *anchor,
		    void *ev)
{
	int rc;

	(void)anchor;
	if (mock_enter("daos_cont_list_snap", &rc))
		return rc;
	if (ev || names || !nr)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	struct handle *c = c_live(coh.cookie);
	if (!c) {
		rc = c_gone(coh.cookie);
	} else {
		struct container *ct = &conts[c->cont];
		for (int i = 0; epochs && i < ct->nsnap && i < *nr; i++)
			epochs[i] = ct->snaps[i];
		*nr = ct->nsnap;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

int
daos_cont_destroy_snap(daos_handle_t coh, daos_epoch_range_t epr, void *ev)
{
	int rc;

	if (mock_enter("daos_cont_destroy_snap", &rc))
		return rc;
	if (ev)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	struct handle *c = c_live(coh.cookie);
	if (!c) {
		rc = c_gone(coh.cookie);
	} else {
		struct container *ct = &conts[c->cont];
		int               k  = 0;
		for (int i = 0; i < ct->nsnap; i++)
			if (ct->snaps[i] < epr.epr_lo || ct->snaps[i] > epr.epr_hi)
				ct->snaps[k++] = ct->snaps[i];
		rc        = k == ct->nsnap ? -DER_NONEXIST : 0;
		ct->nsnap = k;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/* ------------------------------------------------------------------------ */
/* Objects, key-value, arrays, transactions                                 */
/*                                                                          */
/* Records: (container, oid, dkey, akey) -> a single value, or one record  */
/* of an array value per index. A transaction writes pending records       */
/* tagged with its handle; commit publishes them, abort and restart drop   */
/* them. Reads through a transaction see the newest committed records, and  */
/* not its own pending ones. No conflict of transactions is found here: a   */
/* commit asks for a restart only when a test makes it do so, when the pool  */
/* map has changed since the first request of a run with reads, or when the  */
/* layout of an object handle is for another pool map than that of the run.  */
/* Build variants: -DNO_KV and -DNO_ARRAY leave out those groups.           */

typedef struct {
	uint64_t lo, hi;
} daos_obj_id_t;
typedef struct {
	uint32_t sg_nr;
	uint32_t sg_nr_out;
	d_iov_t *sg_iovs;
} d_sg_list_t;
typedef struct {
	uint64_t rx_idx, rx_nr;
} daos_recx_t;
typedef struct {
	d_iov_t      iod_name;
	uint32_t     iod_type;
	uint64_t     iod_size;
	uint64_t     iod_flags;
	uint32_t     iod_nr;
	daos_recx_t *iod_recxs;
} daos_iod_t;
typedef struct {
	uint64_t kd_key_len;
	uint32_t kd_val_type;
} daos_key_desc_t;
typedef struct {
	uint16_t da_type, da_shard;
	uint32_t da_flags;
	uint64_t da_sub_anchors;
	uint8_t  da_buf[104];
} daos_anchor_t;
typedef struct {
	uint64_t rg_idx, rg_len;
} daos_range_t;
typedef struct {
	uint64_t      arr_nr;
	daos_range_t *arr_rgs;
	uint64_t      arr_nr_short_read, arr_nr_read;
} daos_array_iod_t;
typedef struct {
	uint64_t st_size, st_max_epoch;
} daos_array_stbuf_t;

#define OBJ_BASE      0x3000000000ull
#define TX_BASE       0x4000000000ull
#define MAX_RECS      16384
#define MAX_KEY       256
#define MAX_OBJS      1024
#define MAX_TXS       256
#define DER_KEY2BIG   2012
#define DER_REC2BIG   2013
#define OO_RW         4u
#define TF_RDONLY     1u
#define TF_ZERO_COPY  2u
#define COND_PUNCH    1u
#define COND_DKEY_INS 2u
#define COND_DKEY_UPD 4u
#define COND_DKEY_GET 8u
#define COND_AKEY_INS 16u
#define COND_AKEY_UPD 32u
#define COND_AKEY_GET 64u
#define GET_MAX       1u
#define GET_MIN       2u
#define GET_DKEY      4u
#define GET_AKEY      8u
#define GET_RECX      16u
#define K_OBJ         1
#define K_KV          2
#define K_ARRAY       3

struct rec {
	int      used;
	int      cont;
	uint64_t lo, hi;
	uint8_t  dkey[MAX_KEY];
	size_t   dlen;
	uint8_t  akey[MAX_KEY];
	size_t   alen;
	int      single;
	uint64_t idx;   /* record index (array values) */
	uint64_t rsize; /* record size (array values) */
	uint8_t *val;
	size_t   vlen;
	uint64_t tx; /* 0 = committed */
	int      dead; /* pending punch */
};

/*
 * What a transaction did to the keys of an object, in this order: a value of one
 * kind stored under an akey, or a punch. The table grows.
 */
enum { KEY_PUNCH, KEY_SINGLE, KEY_RECORDS };
struct keyop {
	uint64_t tx;
	int      cont;
	uint64_t lo, hi;
	uint8_t  dkey[MAX_KEY]; /* length 0: every dkey */
	size_t   dlen;
	uint8_t  akey[MAX_KEY]; /* length 0: every akey */
	size_t   alen;
	int      what;
	uint64_t rsize; /* of records */
};
static struct keyop *keyops;
static size_t        nkeyops, cap_keyops;

/* The kind of the first value that was stored under an akey, and the size of its
 * records. As in DAOS the kind stays when the akey, the dkey or the object is punched. The servers forget it when they
 * clean up some time later, which is not done here. The table grows. */
static struct keyop *kinds;
static size_t        nkinds, cap_kinds;

struct objh {
	int      used;
	uint64_t cookie;
	uint64_t coh;
	int      cont;
	uint64_t lo, hi;
	int      rw;
	int      kind;
	uint64_t cell, chunk;
	size_t   layout; /* index in layouts */
};

/* The layouts of the open objects: each is for one version of the pool map. An entry is
 * not used again after its handle was closed, because a transaction can still have a
 * request of this handle. The table grows. */
static uint32_t *layouts;
static size_t    nlayouts, cap_layouts;

struct arrmeta {
	int      used;
	int      cont;
	uint64_t lo, hi;
	uint64_t cell, chunk, epoch;
};

/* libdaos transaction states (obj_tx.c, the same in 2.6.4 and 2.8.1). */
#define TXS_OPEN      0
#define TXS_COMMITTED 1
#define TXS_ABORTED   2
#define TXS_FAILED    3 /* after DER_TX_RESTART: only restart or close */
#define DER_ALREADY    1008
#define DER_TX_RESTART 2025

struct txh {
	int       used;
	int       status;
	uint64_t  cookie;
	int       cont;
	int       ro;
	uint64_t  snap;
	pthread_t owner;
	int       owner_set;
	int       refused; /* the error of a write that the servers refuse */
	uint32_t  map;     /* the version of the pool map at the first request, or 0 */
	size_t   *used_lo; /* the layouts of its requests, each once; grows */
	size_t    nlo, cap_lo;
	int       nread, nwrote;
	size_t    last_read, first_write; /* layouts */
};

static struct rec     recs[MAX_RECS];
static struct objh    objs[MAX_OBJS];
static struct arrmeta arrays[MAX_OBJS];
static struct txh     txs[MAX_TXS];

/* What a transaction does to an array besides its records, applied at the
 * commit: a destroy drops the metadata, any other change marks the epoch.
 * The array is named by container and object id; the table grows. */
struct pend {
	uint64_t tx;
	int      cont;
	uint64_t lo, hi;
	int      destroy;
};
static struct pend *pends;
static size_t       npends, cap_pends;

/* The chunks (dkeys) of arrays a listing shows: those written and not
 * punched as a whole, also when every cell in them was punched. Kept apart
 * from the records, with the pending entries and delete marks of
 * transactions that records have; the table grows. */
struct mark {
	int      cont;
	uint64_t lo, hi, c, tx;
	int      dead;
};
static struct mark *marks;
static size_t       nmarks, cap_marks;

/* The entry of chunk c of array (cont, lo, hi) that transaction tx holds
 * (0: the committed one). */
static struct mark *
mark_find(int cont, uint64_t lo, uint64_t hi, uint64_t c, uint64_t tx)
{
	for (size_t i = 0; i < nmarks; i++)
		if (marks[i].cont == cont && marks[i].lo == lo && marks[i].hi == hi &&
		    marks[i].c == c && marks[i].tx == tx)
			return &marks[i];
	return NULL;
}

/* Drop the entries flagged with tx UINT64_MAX. */
static void
marks_compact(void)
{
	size_t k = 0;

	for (size_t i = 0; i < nmarks; i++)
		if (marks[i].tx != UINT64_MAX)
			marks[k++] = marks[i];
	nmarks = k;
}

static uint64_t       next_oid_lo; /* from 0, as in a new container */
static uint64_t       epoch_now   = 1;
static long           cross_thread;
static int            key2big_times;
static long           key2big_report;

/*
 * What a listing keeps in its anchor, for list_locked here and for the
 * listings of libdfs_mock. da_buf has the number of the keys returned so far
 * and the last of them (struct passed): as in DAOS, a listing goes on behind that
 * key, also when keys before it have been removed. da_sub_anchors is what it is
 * in libdaos: 0, or
 * memory attached for a listing that asks several shards of an erasure-code
 * object. It is attached at the start of a list call, stays over failed
 * calls, and is freed by the call that reaches the end of the listing or the
 * end of one group. All of it is guarded by list_lock, a lock under which no
 * other lock is taken.
 */
static pthread_mutex_t list_lock = PTHREAD_MUTEX_INITIALIZER;
static long            list_attached[2]; /* by kind: 0 objects, 1 directories */
static int             list_ec_akeys;
static long            list_group_keys;
static int             list_fail_first;
static long            list_in_tx;

/* The attachments are in a list, so that the memory of a listing that a test
 * leaves unfinished on purpose is still reachable for a leak checker; the
 * tests look at the counts above. */
struct passed {
	uint64_t returned;
	uint64_t len;
	uint64_t hash;
	uint8_t  head[80]; /* the first bytes of the key */
};

struct attachment {
	int                dir;
	struct attachment *prev, *next;
};
static struct attachment *list_first;

/* True for the redundancy values of the erasure-code classes. */
int
mock_class_is_ec(unsigned ord)
{
	return ord >= 32 && ord < 50;
}

/* The start of one list call. `attaches`: the listing asks several shards;
 * `dir`: it is one of libdfs_mock. A result other than 0 is the injected one
 * of the call, returned with the memory attached. */
int
mock_list_begin(void *a, int attaches, int dir)
{
	daos_anchor_t *anchor = a;
	uint64_t       pos;
	int            rc = 0;

	if (!attaches || anchor->da_sub_anchors)
		return 0;
	struct attachment *m = malloc(sizeof(*m));
	if (!m)
		abort();
	m->dir                 = dir;
	anchor->da_sub_anchors = (uint64_t)(uintptr_t)m;
	memcpy(&pos, anchor->da_buf, sizeof(pos));
	pthread_mutex_lock(&list_lock);
	list_attached[dir]++;
	m->prev = NULL;
	m->next = list_first;
	if (list_first)
		list_first->prev = m;
	list_first = m;
	if (pos == 0) {
		rc              = list_fail_first;
		list_fail_first = 0;
	}
	pthread_mutex_unlock(&list_lock);
	return rc;
}

static uint64_t
key_hash(const uint8_t *key, size_t len)
{
	uint64_t h = 14695981039346656037ull;

	for (size_t i = 0; i < len; i++)
		h = (h ^ key[i]) * 1099511628211ull;
	return h;
}

/* Whether a key comes before (< 0) or behind (> 0) the last one of a listing.
 * Keys are listed in the order of their first bytes, as many as `head` has,
 * and longer ones that share them in the order of their hashes: the anchor
 * tells what comes next also when the last key itself is gone. */
static int
key_place(const uint8_t *key, size_t len, const struct passed *last)
{
	const size_t room = sizeof(last->head);
	size_t       a    = len < room ? len : room;
	size_t       b    = last->len < room ? last->len : room;
	int          c    = memcmp(key, last->head, a < b ? a : b);
	uint64_t     h;

	if (c)
		return c;
	if (a != b)
		return a < b ? -1 : 1;
	if (len <= room || last->len <= room)
		return (len > room) - (last->len > room);
	h = key_hash(key, len);
	return (h > last->hash) - (h < last->hash);
}

static void
set_last(struct passed *m, const uint8_t *key, size_t len)
{
	m->len  = len;
	m->hash = key_hash(key, len);
	memcpy(m->head, key, len < sizeof(m->head) ? len : sizeof(m->head));
}

/* The order of two keys in a listing. */
int
mock_key_order(const void *a, size_t alen, const void *b, size_t blen)
{
	struct passed m = {0};

	set_last(&m, b, blen);
	return key_place(a, alen, &m);
}

/*
 * The next keys of a listing of the `total` keys there are now, which are in
 * the order of mock_key_order: at most `max`, in `cap` bytes, and none of a
 * later group. Sets *first and *n and moves the anchor past them. Returns 1,
 * with the anchor where it was and the length in *need, when the first key
 * does not fit. With memory attached the client copies the keys itself, and
 * takes a key that ends exactly at the end of the buffer for one that does
 * not fit.
 */
int
mock_list_page(void *a, const void *const *keys, const size_t *lens, size_t total, size_t max,
	       size_t cap, size_t *first, size_t *n, uint64_t *need)
{
	daos_anchor_t     *anchor = a;
	struct attachment *m      = (struct attachment *)(uintptr_t)anchor->da_sub_anchors;
	struct passed      mark;
	size_t             used = 0, pos = 0, end, in_group = SIZE_MAX;

	_Static_assert(sizeof(mark) == sizeof(anchor->da_buf), "struct passed fills da_buf");
	memcpy(&mark, anchor->da_buf, sizeof(mark));
	pthread_mutex_lock(&list_lock);
	if (m && list_group_keys > 0)
		in_group = list_group_keys - mark.returned % list_group_keys;
	pthread_mutex_unlock(&list_lock);
	while (mark.returned && pos < total && key_place(keys[pos], lens[pos], &mark) <= 0)
		pos++;
	end = pos;
	while (end < total && end - pos < in_group && end - pos < max) {
		size_t to = used + lens[end];
		if (to > cap || (m && to == cap)) {
			if (end == pos) {
				*need = lens[end];
				return 1;
			}
			break;
		}
		used = to;
		end++;
	}
	*first = pos;
	*n     = end - pos;
	if (end > pos) {
		mark.returned += end - pos;
		set_last(&mark, keys[end - 1], lens[end - 1]);
		memcpy(anchor->da_buf, &mark, sizeof(mark));
	}
	if (end >= total)
		anchor->da_type = 3;
	if (m && (end >= total || end - pos == in_group)) {
		pthread_mutex_lock(&list_lock);
		list_attached[m->dir]--;
		if (m->prev)
			m->prev->next = m->next;
		else
			list_first = m->next;
		if (m->next)
			m->next->prev = m->prev;
		pthread_mutex_unlock(&list_lock);
		free(m);
		anchor->da_sub_anchors = 0;
	}
	return 0;
}

/* Unfinished listings of objects, or of directories, with memory attached. */
long
mock_attached(int dir)
{
	long n;

	pthread_mutex_lock(&list_lock);
	n = list_attached[dir];
	pthread_mutex_unlock(&list_lock);
	return n;
}

long
mock_attached_listings(void)
{
	return mock_attached(0);
}

/* Whether akey listings of erasure-code objects attach memory too, as they do
 * when a group has lost its parity shard. */
void
mock_set_ec_akeys(int on)
{
	pthread_mutex_lock(&list_lock);
	list_ec_akeys = on;
	pthread_mutex_unlock(&list_lock);
}

/* Keys of one group of an erasure-code object (<= 0: one group): the memory
 * is freed at the end of each group, and the next call attaches again. */
void
mock_set_ec_group_keys(long keys)
{
	pthread_mutex_lock(&list_lock);
	list_group_keys = keys;
	pthread_mutex_unlock(&list_lock);
}

/* List calls of objects and key-value objects made with a transaction handle,
 * without those an injected failure refused. */
long
mock_list_calls_in_tx(void)
{
	long n;

	pthread_mutex_lock(&list_lock);
	n = list_in_tx;
	pthread_mutex_unlock(&list_lock);
	return n;
}

/* Make the next call that starts a listing with attached memory return `rc`
 * with that memory attached. `rc` is what the function returns: an errno for
 * dfs_*, a negative DER code for daos_*. */
void
mock_fail_first_list_attached(int rc)
{
	pthread_mutex_lock(&list_lock);
	list_fail_first = rc;
	pthread_mutex_unlock(&list_lock);
}

/* Commits from a thread other than the one that opened the transaction. */
long
mock_tx_cross_thread(void)
{
	long n;

	pthread_mutex_lock(&lock);
	n = cross_thread;
	pthread_mutex_unlock(&lock);
	return n;
}

/* Make the next `times` list calls return -DER_KEY2BIG reporting `report`
 * as the key length (negative: the buffer's own capacity, an exact fit). */
void
mock_set_key2big(int times, long report)
{
	pthread_mutex_lock(&lock);
	key2big_times  = times;
	key2big_report = report;
	pthread_mutex_unlock(&lock);
}

/* Live object, KV and array handles. */
long
mock_live_objs(void)
{
	long n = 0;

	pthread_mutex_lock(&lock);
	for (int i = 0; i < MAX_OBJS; i++)
		n += objs[i].used;
	pthread_mutex_unlock(&lock);
	return n;
}

/* Live transactions. */
long
mock_live_txs(void)
{
	long n = 0;

	pthread_mutex_lock(&lock);
	for (int i = 0; i < MAX_TXS; i++)
		n += txs[i].used;
	pthread_mutex_unlock(&lock);
	return n;
}

static int
otype(uint64_t hi)
{
	return (int)(hi >> 56);
}

static int
dkey_int(uint64_t hi)
{
	int t = otype(hi);
	return t == 2 || t == 4 || t == 9 || t == 11 || t == 12 || t == 13;
}

static int
akey_int(uint64_t hi)
{
	int t = otype(hi);
	return t == 3 || t == 4;
}

static struct objh *
o_find(uint64_t cookie)
{
	for (int i = 0; i < MAX_OBJS; i++)
		if (objs[i].used && objs[i].cookie == cookie)
			return &objs[i];
	return NULL;
}

static struct txh *
t_find(uint64_t cookie)
{
	for (int i = 0; i < MAX_TXS; i++)
		if (txs[i].used && txs[i].cookie == cookie)
			return &txs[i];
	return NULL;
}

static struct arrmeta *
a_find(int cont, uint64_t lo, uint64_t hi, int create)
{
	for (int i = 0; i < MAX_OBJS; i++)
		if (arrays[i].used && arrays[i].cont == cont && arrays[i].lo == lo && arrays[i].hi == hi)
			return &arrays[i];
	if (!create)
		return NULL;
	for (int i = 0; i < MAX_OBJS; i++)
		if (!arrays[i].used) {
			memset(&arrays[i], 0, sizeof(arrays[i]));
			arrays[i].used = 1;
			arrays[i].cont = cont;
			arrays[i].lo   = lo;
			arrays[i].hi   = hi;
			return &arrays[i];
		}
	abort();
}

/* Key bytes of an iov; integer keys must be 8 bytes at an aligned address. */
static int
key_of(const d_iov_t *iov, int is_int, const uint8_t **k, size_t *len)
{
	if (!iov || !iov->iov_buf || iov->iov_len == 0 || iov->iov_len > MAX_KEY ||
	    iov->iov_len > iov->iov_buf_len)
		return -DER_INVAL;
	if (is_int) {
		if (iov->iov_len != 8)
			return -DER_INVAL;
		if ((uintptr_t)iov->iov_buf % 8 != 0) {
			fprintf(stderr, "integer key at an unaligned address\n");
			abort();
		}
	}
	*k   = iov->iov_buf;
	*len = iov->iov_len;
	return 0;
}

/* The committed record. As in DAOS, a read in a transaction does not see the
 * changes staged in that transaction: they are applied at the commit. */
static struct rec *
r_find(int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl, const uint8_t *a, size_t al,
       int single, uint64_t idx)
{
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (!r->used || r->tx != 0 || r->cont != cont || r->lo != lo || r->hi != hi ||
		    r->dlen != dl || memcmp(r->dkey, d, dl) || r->alen != al ||
		    memcmp(r->akey, a, al) || r->single != single || (!single && r->idx != idx))
			continue;
		return r;
	}
	return NULL;
}

/* The types with one value for a dkey, whatever its akey is called. */
static int
one_value(uint64_t hi)
{
	return otype(hi) >= 8 && otype(hi) <= 13;
}

/* Values of the objects with one value for a dkey are kept under the akey "0". */
static void
kept_akey(uint64_t hi, const uint8_t **a, size_t *al)
{
	if (one_value(hi)) {
		*a  = (const uint8_t *)"0";
		*al = 1;
	}
}

static int
same_akey(const struct keyop *k, const struct keyop *l)
{
	return k->cont == l->cont && k->lo == l->lo && k->hi == l->hi && k->dlen == l->dlen &&
	       !memcmp(k->dkey, l->dkey, k->dlen) && k->alen == l->alen &&
	       !memcmp(k->akey, l->akey, k->alen);
}

/* The first value that was stored under the akey of `k`, or NULL. */
static const struct keyop *
first_of(const struct keyop *k)
{
	for (size_t i = 0; i < nkinds; i++)
		if (same_akey(&kinds[i], k))
			return &kinds[i];
	return NULL;
}

/* The answer of the servers to the value `k` after the value `first` (or NULL) under the
 * same akey. */
static int
clash(const struct keyop *first, const struct keyop *k)
{
	if (!first || (first->what == k->what && first->rsize == k->rsize))
		return 0;
	return first->what == k->what ? -DER_INVAL : -DER_NO_PERM;
}

/* A value was stored under the akey of `k`. */
static void
kind_set(const struct keyop *k)
{
	if (first_of(k))
		return;
	if (nkinds == cap_kinds) {
		cap_kinds = cap_kinds ? 2 * cap_kinds : 64;
		kinds     = realloc(kinds, cap_kinds * sizeof(*kinds));
		if (!kinds)
			abort();
	}
	kinds[nkinds++] = *k;
}

static struct keyop
keyop_new(uint64_t tx, int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl,
	  const uint8_t *a, size_t al, int what)
{
	struct keyop k = {.tx = tx, .cont = cont, .lo = lo, .hi = hi, .what = what};

	if (d)
		memcpy(k.dkey, d, k.dlen = dl);
	if (a)
		memcpy(k.akey, a, k.alen = al);
	return k;
}

/* The error for a value of the kind `what`, with records of `rsize` bytes, or 0. */
static int
refused(int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl, const uint8_t *a,
	size_t al, int what, uint64_t rsize)
{
	struct keyop k = keyop_new(0, cont, lo, hi, d, dl, a, al, what);

	k.rsize = rsize;
	return clash(first_of(&k), &k);
}

static void
keyop_add(struct keyop k)
{
	/* A second write of the same kind and record size under the same keys adds no entry,
	 * unless another kind or size or any punch of the transaction came between. Nor does
	 * a second punch of the same keys, when nothing came between. */
	for (size_t i = nkeyops; i-- > 0;) {
		const struct keyop *l = &keyops[i];

		if (l->tx != k.tx)
			continue;
		int same = same_akey(l, &k);
		if (same && l->what == k.what && l->rsize == k.rsize)
			return;
		if (same || l->what == KEY_PUNCH || k.what == KEY_PUNCH)
			break;
	}
	if (nkeyops == cap_keyops) {
		cap_keyops = cap_keyops ? 2 * cap_keyops : 64;
		keyops     = realloc(keyops, cap_keyops * sizeof(*keyops));
		if (!keyops)
			abort();
	}
	keyops[nkeyops++] = k;
}

static int
r_put(int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl, const uint8_t *a, size_t al,
      int single, uint64_t idx, uint64_t rsize, const void *val, size_t vlen, uint64_t tx, int dead)
{
	struct rec *slot = NULL;
	uint8_t    *copy = NULL;

	/* The copy is made before anything changes; no `val` stores zeros. */
	if (vlen) {
		copy = malloc(vlen);
		if (!copy)
			return -DER_NOMEM;
		if (val)
			memcpy(copy, val, vlen);
		else
			memset(copy, 0, vlen);
	}
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (r->used && r->tx == tx && r->cont == cont && r->lo == lo && r->hi == hi &&
		    r->dlen == dl && !memcmp(r->dkey, d, dl) && r->alen == al &&
		    !memcmp(r->akey, a, al) && r->single == single && (single || r->idx == idx)) {
			slot = r;
			free(r->val);
			break;
		}
	}
	for (int i = 0; !slot && i < MAX_RECS; i++)
		if (!recs[i].used)
			slot = &recs[i];
	if (!slot)
		abort();
	slot->used   = 1;
	slot->cont   = cont;
	slot->lo     = lo;
	slot->hi     = hi;
	slot->dlen   = dl;
	slot->alen   = al;
	slot->single = single;
	slot->idx    = idx;
	slot->rsize  = rsize;
	slot->tx     = tx;
	slot->dead   = dead;
	memcpy(slot->dkey, d, dl);
	memcpy(slot->akey, a, al);
	slot->vlen = vlen;
	slot->val  = copy;
	if (!dead) {
		struct keyop k = keyop_new(tx, cont, lo, hi, d, dl, a, al,
					   single ? KEY_SINGLE : KEY_RECORDS);
		k.rsize = single ? 0 : rsize;
		if (tx)
			keyop_add(k);
		else
			kind_set(&k);
	}
	return 0;
}

static void
r_drop(struct rec *r)
{
	free(r->val);
	memset(r, 0, sizeof(*r));
}

/* Whether a record is under these keys; `d` or `a` NULL: under any. */
static int
r_match(const struct rec *r, int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl,
	const uint8_t *a, size_t al)
{
	if (!r->used || r->cont != cont || r->lo != lo || r->hi != hi)
		return 0;
	if (d && (r->dlen != dl || memcmp(r->dkey, d, dl)))
		return 0;
	if (a && (r->alen != al || memcmp(r->akey, a, al)))
		return 0;
	return 1;
}

/*
 * Punch what matches. Two passes: first every matching record of this
 * transaction is dropped, or without one every committed record; then, in a
 * transaction, one delete marker of the transaction is added for every
 * committed record that matches. In one pass a marker written into a free
 * slot ahead of the cursor would be met by the same loop and dropped again.
 */
static void
r_punch(int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl, const uint8_t *a, size_t al,
	uint64_t tx)
{
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (r_match(r, cont, lo, hi, d, dl, a, al) && r->tx == tx)
			r_drop(r);
	}
	if (!tx)
		return;
	keyop_add(keyop_new(tx, cont, lo, hi, d, dl, a, al, KEY_PUNCH));
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (r_match(r, cont, lo, hi, d, dl, a, al) && r->tx == 0)
			r_put(cont, lo, hi, r->dkey, r->dlen, r->akey, r->alen, r->single, r->idx,
			      r->rsize, NULL, 0, tx, 1);
	}
}

/* Is there a committed record under dkey (and akey, when given)? */
static int
r_committed(int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl, const uint8_t *a,
	    size_t al)
{
	for (int i = 0; i < MAX_RECS; i++) {
		const struct rec *r = &recs[i];
		if (r_match(r, cont, lo, hi, d, dl, a, al) && r->tx == 0 && !r->dead)
			return 1;
	}
	return 0;
}

/* As r_committed, for one kind of value. */
static int
r_holds(const struct objh *o, const uint8_t *d, size_t dl, const uint8_t *a, size_t al, int single)
{
	for (int i = 0; i < MAX_RECS; i++) {
		const struct rec *r = &recs[i];
		if (r_match(r, o->cont, o->lo, o->hi, d, dl, a, al) && r->tx == 0 && !r->dead &&
		    !r->single == !single)
			return 1;
	}
	return 0;
}

/* The error for transaction tx when it stores one kind of value where the other was first,
 * or records of another size, or 0. The first one can be there or in the transaction. A
 * punch before or after it does not change this. */
static int
other_kind(uint64_t tx)
{
	for (size_t i = 0; i < nkeyops; i++) {
		const struct keyop *k = &keyops[i];

		if (k->tx != tx || k->what == KEY_PUNCH)
			continue;
		const struct keyop *first = first_of(k);
		for (size_t j = 0; j < i && !first; j++)
			if (keyops[j].tx == tx && keyops[j].what != KEY_PUNCH &&
			    same_akey(&keyops[j], k))
				first = &keyops[j];
		int rc = clash(first, k);
		if (rc)
			return rc;
	}
	return 0;
}

/* The end of transaction tx. Its punches also remove what others stored since. */
static void
keyops_end(uint64_t tx, int commit)
{
	size_t left = 0;

	for (size_t i = 0; i < nkeyops; i++) {
		const struct keyop *k = &keyops[i];

		if (k->tx != tx) {
			keyops[left++] = *k;
			continue;
		}
		if (commit && k->what != KEY_PUNCH)
			kind_set(k);
		for (int j = 0; commit && k->what == KEY_PUNCH && j < MAX_RECS; j++)
			if (!recs[j].tx && r_match(&recs[j], k->cont, k->lo, k->hi,
						   k->dlen ? k->dkey : NULL, k->dlen,
						   k->alen ? k->akey : NULL, k->alen))
				r_drop(&recs[j]);
	}
	nkeyops = left;
}

/* Whether a transaction handle of the container is open. */
static int
txs_in(int cont)
{
	for (int i = 0; i < MAX_TXS; i++)
		if (txs[i].used && txs[i].cont == cont)
			return 1;
	return 0;
}

/* A container is destroyed, and another one can get its slot: drop what it held.
 * Handles that are left do not add to it. To open an object or a transaction with them, or
 * to close something, still works, because libdaos does not ask the servers. Calls for data
 * fail with -DER_NO_HDL, those about the container with -DER_NONEXIST, and a mount with
 * ENOENT. */
static void
objs_forget(int cont)
{
	size_t left = 0;

	for (int i = 0; i < MAX_RECS; i++)
		if (recs[i].used && recs[i].cont == cont)
			r_drop(&recs[i]);
	for (size_t i = 0; i < nkeyops; i++)
		if (keyops[i].cont != cont)
			keyops[left++] = keyops[i];
	nkeyops = left;
	left    = 0;
	for (size_t i = 0; i < nkinds; i++)
		if (kinds[i].cont != cont)
			kinds[left++] = kinds[i];
	nkinds = left;
	for (int i = 0; i < MAX_OBJS; i++)
		if (arrays[i].cont == cont)
			arrays[i].used = 0;
	left = 0;
	for (size_t i = 0; i < npends; i++)
		if (pends[i].cont != cont)
			pends[left++] = pends[i];
	npends = left;
	for (size_t i = 0; i < nmarks; i++)
		if (marks[i].cont == cont)
			marks[i].tx = UINT64_MAX;
	marks_compact();
}

/* Transaction t has a request of a handle with the layout lo. */
static void
tx_request(struct txh *t, size_t lo, int write)
{
	t->map = pool_map_version;
	if (!write) {
		t->nread++;
		t->last_read = lo;
	} else if (!t->nwrote++) {
		t->first_write = lo;
	}
	for (size_t i = 0; i < t->nlo; i++)
		if (t->used_lo[i] == lo)
			return;
	if (t->nlo == t->cap_lo) {
		t->cap_lo  = t->cap_lo ? 2 * t->cap_lo : 16;
		t->used_lo = realloc(t->used_lo, t->cap_lo * sizeof(*t->used_lo));
		if (!t->used_lo)
			abort();
	}
	t->used_lo[t->nlo++] = lo;
}

static void
tx_forget_requests(struct txh *t)
{
	t->map = 0;
	t->nlo = 0;
	t->nread = t->nwrote = 0;
}

/* Whether the commit of t asks for a restart because the pool map has changed, or a layout
 * is not for this map. With reads, another map than that of the first request is enough, and
 * no handle gets a new layout. Otherwise one does, as in libdaos: that of the last read, or
 * of the first write when there is no read. */
static int
old_layout(const struct txh *t)
{
	int old = t->map && t->map != pool_map_version;

	if (old && t->nread)
		return 1;
	for (size_t i = 0; i < t->nlo; i++)
		old |= layouts[t->used_lo[i]] != pool_map_version;
	if (old)
		layouts[t->nread ? t->last_read : t->first_write] = pool_map_version;
	return old;
}

static void tx_fail_locked(struct txh *t, daos_handle_t th, int rc);

/* Check a data call: object handle, transaction, write permission. A call without a
 * transaction and a read in one bring the layout of the handle up to date. */
static int
data_check(daos_handle_t oh, daos_handle_t th, int write, struct objh **o)
{
	*o = o_find(oh.cookie);
	if (!*o || !conts[(*o)->cont].used)
		return -DER_NO_HDL;
	if (write && !(*o)->rw)
		return -DER_NO_PERM;
	if (th.cookie) {
		struct txh *t = t_find(th.cookie);
		if (!t || t->cont != (*o)->cont)
			return -DER_NO_HDL;
		if (write && t->ro)
			return -DER_NO_PERM;
		if (t->status != TXS_OPEN)
			return -DER_NO_PERM;
		if (!t->owner_set) {
			t->owner     = pthread_self();
			t->owner_set = 1;
		}
		/* libdaos compares the pool map with that of the first request. */
		if (t->map && t->map != pool_map_version) {
			tx_fail_locked(t, th, -DER_TX_RESTART);
			return -DER_TX_RESTART;
		}
		/* The reads of a snapshot are not a part of the transaction. */
		if (!t->snap)
			tx_request(t, (*o)->layout, write);
		if (write)
			return 0;
	}
	layouts[(*o)->layout] = pool_map_version;
	return 0;
}

static int
obj_open_kind(daos_handle_t coh, daos_obj_id_t oid, unsigned mode, daos_handle_t *oh, int kind,
	      uint64_t cell, uint64_t chunk)
{
	struct handle *c = h_find(coh.cookie, H_CONT);

	if (!c)
		return -DER_NO_HDL;
	if ((mode & OO_RW) && !c->rw)
		return -DER_NO_PERM;
	if (nlayouts == cap_layouts) {
		cap_layouts = cap_layouts ? 2 * cap_layouts : 64;
		layouts     = realloc(layouts, cap_layouts * sizeof(*layouts));
		if (!layouts)
			abort();
	}
	for (int i = 0; i < MAX_OBJS; i++)
		if (!objs[i].used) {
			objs[i].used   = 1;
			objs[i].cookie = OBJ_BASE + next_cookie++;
			objs[i].coh    = coh.cookie;
			objs[i].cont   = c->cont;
			objs[i].lo     = oid.lo;
			objs[i].hi     = oid.hi;
			objs[i].rw     = (mode & OO_RW) != 0;
			objs[i].kind   = kind;
			objs[i].cell   = cell;
			objs[i].chunk  = chunk;
			objs[i].layout = nlayouts;
			layouts[nlayouts++] = pool_map_version;
			c->users++;
			oh->cookie = objs[i].cookie;
			return 0;
		}
	abort();
}

static int
obj_close_kind(daos_handle_t oh, int kind)
{
	struct objh *o = o_find(oh.cookie);

	if (!o)
		return -DER_NO_HDL;
	if (o->kind != kind)
		return -DER_INVAL;
	struct handle *c = h_find(o->coh, H_CONT);
	if (c)
		c->users--;
	o->used = 0;
	return 0;
}

#define LOCKED(expr)                                                                               \
	do {                                                                                       \
		pthread_mutex_lock(&lock);                                                         \
		int _r = (expr);                                                                   \
		pthread_mutex_unlock(&lock);                                                       \
		return _r;                                                                         \
	} while (0)

#define MOCK_ENTER(name)                                                                           \
	do {                                                                                       \
		int _rc;                                                                           \
		if (mock_enter(name, &_rc))                                                        \
			return _rc;                                                                \
		if ((_rc = event_der()))                                                           \
			return _rc;                                                                \
	} while (0)

static void tx_call_failed(daos_handle_t th, int rc);

/* As MOCK_ENTER, for a call that can be a part of a transaction. */
#define MOCK_ENTER_TX(name, th)                                                                    \
	do {                                                                                       \
		int _rc;                                                                           \
		if (mock_enter(name, &_rc)) {                                                      \
			tx_call_failed(th, _rc);                                                   \
			return _rc;                                                                \
		}                                                                                  \
		if ((_rc = event_der()))                                                           \
			return _rc;                                                                \
	} while (0)

int
daos_cont_alloc_oids(daos_handle_t coh, uint64_t num, uint64_t *oid, void *ev)
{
	MOCK_ENTER("daos_cont_alloc_oids");
	if (ev || !oid || !num)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	int rc = c_live(coh.cookie) ? 0 : c_gone(coh.cookie);
	if (!rc) {
		*oid = next_oid_lo;
		next_oid_lo += num;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

#ifdef NO_V2_NAMES
#define GEN_OID_NAME daos_obj_generate_oid
#else
#define GEN_OID_NAME daos_obj_generate_oid2
#endif

/* Unlike the library, this does not check whether the class fits the pool. */
int
GEN_OID_NAME(daos_handle_t coh, daos_obj_id_t *oid, uint32_t type, uint32_t cid, uint16_t hints,
	     uint32_t args)
{
	(void)args;
	MOCK_ENTER("daos_obj_generate_oid");
	if (!oid || type > 14 || type == 1)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	int rc = h_find(coh.cookie, H_CONT) ? 0 : -DER_NO_HDL;
	pthread_mutex_unlock(&lock);
	if (rc)
		return rc;
	if (cid == 0)
		cid = (hints & 4) ? ((8u << 24) | 1) : ((1u << 24) | 1);
	oid->hi = (oid->hi & 0xffffffffull) | ((uint64_t)type << 56) | ((uint64_t)(cid >> 24) << 48) |
		  ((uint64_t)(cid & 0xffff) << 32);
	return 0;
}

int
daos_oclass_name2id(const char *name)
{
	int rc;

	if (mock_enter("daos_oclass_name2id", &rc))
		return rc;
	if (!strcmp(name, "S1"))
		return (1 << 24) | 1;
	if (!strcmp(name, "RP_2G1"))
		return (8 << 24) | 1;
	return 0;
}

int
daos_oclass_id2name(uint32_t id, char *name)
{
	int rc;

	if (mock_enter("daos_oclass_id2name", &rc))
		return rc;
	if (id == ((1u << 24) | 1))
		strcpy(name, "S1");
	else if (id == ((8u << 24) | 1))
		strcpy(name, "RP_2G1");
	else
		return -DER_NONEXIST;
	return 0;
}

int
daos_obj_open(daos_handle_t coh, daos_obj_id_t oid, unsigned mode, daos_handle_t *oh, void *ev)
{
	MOCK_ENTER("daos_obj_open");
	if (ev || !oh)
		return -DER_INVAL;
	LOCKED(obj_open_kind(coh, oid, mode, oh, K_OBJ, 0, 0));
}

int
daos_obj_close(daos_handle_t oh, void *ev)
{
	MOCK_ENTER("daos_obj_close");
	if (ev)
		return -DER_INVAL;
	LOCKED(obj_close_kind(oh, K_OBJ));
}

static int
update_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey, unsigned nr,
	      daos_iod_t *iods, d_sg_list_t *sgls)
{
	struct objh   *o;
	const uint8_t *d, *a;
	size_t         dl, al;
	int            rc = data_check(oh, th, 1, &o);

	if (rc)
		return rc;
	if (!nr || !iods || !sgls)
		return -DER_INVAL;
	if ((rc = key_of(dkey, dkey_int(o->hi), &d, &dl)))
		return rc;
	int dexists = 0;
	for (int i = 0; i < MAX_RECS && !dexists; i++)
		dexists = recs[i].used && !recs[i].dead && recs[i].cont == o->cont &&
			  recs[i].lo == o->lo && recs[i].hi == o->hi && recs[i].dlen == dl &&
			  !memcmp(recs[i].dkey, d, dl) && recs[i].tx == 0;
	/* Where a dkey has one value, the servers look at its kind before a condition. */
	int kind  = iods[0].iod_type == 1 ? KEY_SINGLE : KEY_RECORDS;
	int other = one_value(o->hi) &&
		    refused(o->cont, o->lo, o->hi, d, dl, (const uint8_t *)"0", 1, kind, 0) ==
			-DER_NO_PERM;
	if ((flags & COND_DKEY_INS) && dexists && !other)
		return -DER_EXIST;
	if ((flags & COND_DKEY_UPD) && !dexists)
		return -DER_NONEXIST;
	/* Every akey and its condition is checked before anything is stored. */
	for (unsigned i = 0; i < nr; i++) {
		daos_iod_t *iod = &iods[i];
		if ((rc = key_of(&iod->iod_name, akey_int(o->hi), &a, &al)))
			return rc;
		kept_akey(o->hi, &a, &al);
		if (sgls[i].sg_nr != 1 || !sgls[i].sg_iovs)
			return -DER_INVAL;
		d_iov_t *v = &sgls[i].sg_iovs[0];
		/* The akey exists with a single value or with records. */
		int aexists = r_committed(o->cont, o->lo, o->hi, d, dl, a, al);
		if ((flags & COND_AKEY_INS) && aexists && !other)
			return -DER_EXIST;
		if ((flags & COND_AKEY_UPD) && !aexists)
			return -DER_NONEXIST;
		/* The servers refuse an akey that comes twice. */
		for (unsigned k = 0; k < i; k++) {
			const uint8_t *b;
			size_t         bl;

			if ((rc = key_of(&iods[k].iod_name, akey_int(o->hi), &b, &bl)))
				return rc;
			kept_akey(o->hi, &b, &bl);
			if (al != bl || memcmp(a, b, al))
				continue;
			if (!th.cookie)
				return -DER_NO_PERM;
			t_find(th.cookie)->refused = -DER_NO_PERM;
		}
		if (iod->iod_type == 1) {
			if (iod->iod_size != v->iov_len)
				return -DER_INVAL;
		} else if (iod->iod_type == 2) {
			uint64_t recs_nr = 0;
			for (uint32_t k = 0; k < iod->iod_nr; k++)
				recs_nr += iod->iod_recxs[k].rx_nr;
			if (recs_nr * iod->iod_size > v->iov_len)
				return -DER_INVAL;
		} else {
			return -DER_INVAL;
		}
		kind = iod->iod_type == 1 ? KEY_SINGLE : KEY_RECORDS;
		if (!th.cookie && (rc = refused(o->cont, o->lo, o->hi, d, dl, a, al, kind,
						kind == KEY_SINGLE ? 0 : iod->iod_size)))
			return rc;
	}
	for (unsigned i = 0; i < nr; i++) {
		daos_iod_t *iod = &iods[i];
		d_iov_t    *v   = &sgls[i].sg_iovs[0];
		key_of(&iod->iod_name, akey_int(o->hi), &a, &al);
		kept_akey(o->hi, &a, &al);
		if (iod->iod_type == 1) {
			if ((rc = r_put(o->cont, o->lo, o->hi, d, dl, a, al, 1, 0, 0, v->iov_buf,
					v->iov_len, th.cookie, 0)))
				return rc;
			continue;
		}
		uint64_t off = 0;
		for (uint32_t k = 0; k < iod->iod_nr; k++)
			for (uint64_t j = 0; j < iod->iod_recxs[k].rx_nr; j++) {
				if ((rc = r_put(o->cont, o->lo, o->hi, d, dl, a, al, 0,
						iod->iod_recxs[k].rx_idx + j, iod->iod_size,
						(uint8_t *)v->iov_buf + off * iod->iod_size,
						iod->iod_size, th.cookie, 0)))
					return rc;
				off++;
			}
	}
	return 0;
}

static int obj_submit(int fetch, daos_handle_t oh, daos_handle_t th, uint64_t flags,
		      d_iov_t *dkey, unsigned nr, daos_iod_t *iods, d_sg_list_t *sgls, void *ev);

int
daos_obj_update(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey, unsigned nr,
		daos_iod_t *iods, d_sg_list_t *sgls, void *ev)
{
	MOCK_ENTER_TX("daos_obj_update", th);
	/* libdaos refuses the punch condition on an update. */
	if (flags & COND_PUNCH)
		return -DER_INVAL;
	if (ev)
		return obj_submit(0, oh, th, flags, dkey, nr, iods, sgls, ev);
	LOCKED(update_locked(oh, th, flags, dkey, nr, iods, sgls));
}

/* The sizes of array o, where libdaos keeps them: one value under the dkey 0 and
 * the akey "0". NULL for other keys and when there is no array. Only a fetch sees
 * them, and no condition does; an update can store something else there. */
static const uint64_t *
arr_sizes(const struct objh *o, const uint8_t *d, size_t dl, const uint8_t *a, size_t al)
{
	static uint64_t sizes[3]; /* under the lock */
	const uint64_t  zero = 0;

	if (otype(o->hi) != 11 || dl != 8 || memcmp(d, &zero, 8) || al != 1 || a[0] != '0')
		return NULL;
	struct arrmeta *m = a_find(o->cont, o->lo, o->hi, 0);
	if (!m || !m->cell)
		return NULL;
	sizes[0] = 0xdaca55a9daca55a9;
	sizes[1] = m->cell;
	sizes[2] = m->chunk;
	return sizes;
}

static int
fetch_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey, unsigned nr,
	     daos_iod_t *iods, d_sg_list_t *sgls)
{
	struct objh   *o;
	const uint8_t *d, *a;
	size_t         dl, al;
	int            rc = data_check(oh, th, 0, &o), out = 0;

	if (rc)
		return rc;
	if (!nr || !iods)
		return -DER_INVAL;
	if ((rc = key_of(dkey, dkey_int(o->hi), &d, &dl)))
		return rc;
	/* Where a dkey has one value, one of the other kind is not found. */
	if ((flags & COND_DKEY_GET) &&
	    !(one_value(o->hi) ? r_holds(o, d, dl, NULL, 0, iods[0].iod_type == 1)
			       : r_committed(o->cont, o->lo, o->hi, d, dl, NULL, 0)))
		return -DER_NONEXIST;
	for (unsigned i = 0; i < nr; i++) {
		daos_iod_t *iod = &iods[i];
		if ((rc = key_of(&iod->iod_name, akey_int(o->hi), &a, &al)))
			return rc;
		kept_akey(o->hi, &a, &al);
		d_iov_t *v = sgls ? &sgls[i].sg_iovs[0] : NULL;
		if ((flags & COND_AKEY_GET) && !r_holds(o, d, dl, a, al, iod->iod_type == 1))
			return -DER_NONEXIST;
		if (iod->iod_type == 1) {
			struct rec *r   = r_find(o->cont, o->lo, o->hi, d, dl, a, al, 1, 0);
			const void *val = r ? (const void *)r->val : arr_sizes(o, d, dl, a, al);
			size_t      len = r ? r->vlen : val ? 24 : 0;
			iod->iod_size   = len;
			if (v && val) {
				if (len > v->iov_buf_len)
					out = -DER_REC2BIG;
				else
					memcpy(v->iov_buf, val, len);
			}
		} else if (iod->iod_type == 2) {
			uint64_t off = 0, size = 0;
			for (uint32_t k = 0; k < iod->iod_nr; k++)
				for (uint64_t j = 0; j < iod->iod_recxs[k].rx_nr; j++) {
					struct rec *r =
					    r_find(o->cont, o->lo, o->hi, d, dl, a, al, 0,
						   iod->iod_recxs[k].rx_idx + j);
					if (r) {
						size = r->rsize;
						if (v && (off + 1) * r->rsize <= v->iov_buf_len)
							memcpy((uint8_t *)v->iov_buf + off * r->rsize,
							       r->val, r->rsize);
					}
					off++;
				}
			iod->iod_size = size;
		} else {
			return -DER_INVAL;
		}
	}
	return out;
}

int
daos_obj_fetch(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey, unsigned nr,
	       daos_iod_t *iods, d_sg_list_t *sgls, void *ioms, void *ev)
{
	MOCK_ENTER_TX("daos_obj_fetch", th);
	/* libdaos refuses the punch condition on a fetch. */
	if (ioms || (flags & COND_PUNCH))
		return -DER_INVAL;
	if (ev)
		return obj_submit(1, oh, th, flags, dkey, nr, iods, sgls, ev);
	LOCKED(fetch_locked(oh, th, flags, dkey, nr, iods, sgls));
}

int mock_event_submit(const char *name, void *ev, int is_errno, int (*run)(void *arg, int go),
		      void *arg);

/* A fetch or an update made with an event: what its completion needs. The
 * keys, the iod and the list are followed when it completes, not copied
 * now, and the size of a fetch is written then. */
struct obj_req {
	int           fetch;
	daos_handle_t oh;
	d_iov_t      *dkey;
	daos_iod_t   *iod;
	d_sg_list_t  *sgl;
};

static int
obj_run(void *arg, int go)
{
	struct obj_req *r  = arg;
	int             rc = 0;

	if (go) {
		pthread_mutex_lock(&lock);
		if (r->fetch)
			rc = fetch_locked(r->oh, (daos_handle_t){0}, 0, r->dkey, 1, r->iod, r->sgl);
		else
			rc = update_locked(r->oh, (daos_handle_t){0}, 0, r->dkey, 1, r->iod, r->sgl);
		pthread_mutex_unlock(&lock);
	}
	free(r);
	return rc;
}

/* The crate submits one akey without a transaction and without flags; a
 * call that differs is refused. */
static int
obj_submit(int fetch, daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey,
	   unsigned nr, daos_iod_t *iods, d_sg_list_t *sgls, void *ev)
{
	struct obj_req *r;

	if (th.cookie || flags || nr != 1 || !dkey || !iods || (!fetch && !sgls))
		return -DER_INVAL;
	r = calloc(1, sizeof(*r));
	if (!r)
		return -DER_NOMEM;
	r->fetch = fetch;
	r->oh    = oh;
	r->dkey  = dkey;
	r->iod   = iods;
	r->sgl   = sgls;
	return mock_event_submit(fetch ? "daos_obj_fetch" : "daos_obj_update", ev, 0, obj_run, r);
}

static int
punch_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkeys, unsigned ndk,
	     d_iov_t *dkey, d_iov_t *akeys, unsigned nak)
{
	struct objh   *o;
	const uint8_t *d, *a;
	size_t         dl, al;
	int            rc = data_check(oh, th, 1, &o);

	if (rc)
		return rc;
	if (!dkeys && !dkey) {
		r_punch(o->cont, o->lo, o->hi, NULL, 0, NULL, 0, th.cookie);
		return 0;
	}
	/* Every key is checked before anything is punched. */
	for (unsigned i = 0; dkeys && i < ndk; i++)
		if ((rc = key_of(&dkeys[i], dkey_int(o->hi), &d, &dl)))
			return rc;
	if (dkey) {
		if ((rc = key_of(dkey, dkey_int(o->hi), &d, &dl)))
			return rc;
		for (unsigned i = 0; i < nak; i++)
			if ((rc = key_of(&akeys[i], akey_int(o->hi), &a, &al)))
				return rc;
		/* Where the servers have no akeys, they punch none: a transaction
		 * learns it from its commit. */
		if (one_value(o->hi)) {
			if (!th.cookie)
				return -DER_INVAL;
			t_find(th.cookie)->refused = -DER_INVAL;
			return 0;
		}
	}
	/*
	 * A conditional punch needs every key to exist. As in libdaos the check
	 * reads committed data, never the records staged in the same
	 * transaction; a missing key changes nothing.
	 */
	if (flags & COND_PUNCH) {
		for (unsigned i = 0; dkeys && i < ndk; i++) {
			key_of(&dkeys[i], dkey_int(o->hi), &d, &dl);
			if (!r_committed(o->cont, o->lo, o->hi, d, dl, NULL, 0))
				return -DER_NONEXIST;
		}
		if (dkey) {
			key_of(dkey, dkey_int(o->hi), &d, &dl);
			for (unsigned i = 0; i < nak; i++) {
				key_of(&akeys[i], akey_int(o->hi), &a, &al);
				if (!r_committed(o->cont, o->lo, o->hi, d, dl, a, al))
					return -DER_NONEXIST;
			}
		}
	}
	for (unsigned i = 0; dkeys && i < ndk; i++) {
		key_of(&dkeys[i], dkey_int(o->hi), &d, &dl);
		r_punch(o->cont, o->lo, o->hi, d, dl, NULL, 0, th.cookie);
	}
	if (dkey) {
		key_of(dkey, dkey_int(o->hi), &d, &dl);
		for (unsigned i = 0; i < nak; i++) {
			key_of(&akeys[i], akey_int(o->hi), &a, &al);
			r_punch(o->cont, o->lo, o->hi, d, dl, a, al, th.cookie);
		}
	}
	return 0;
}

int
daos_obj_punch(daos_handle_t oh, daos_handle_t th, uint64_t flags, void *ev)
{
	(void)flags;
	MOCK_ENTER_TX("daos_obj_punch", th);
	if (ev)
		return -DER_INVAL;
	LOCKED(punch_locked(oh, th, 0, NULL, 0, NULL, NULL, 0));
}

int
daos_obj_punch_dkeys(daos_handle_t oh, daos_handle_t th, uint64_t flags, unsigned nr,
		     d_iov_t *dkeys, void *ev)
{
	MOCK_ENTER_TX("daos_obj_punch_dkeys", th);
	/* libdaos punches exactly one dkey per call. */
	if (ev || nr != 1 || !dkeys)
		return -DER_INVAL;
	LOCKED(punch_locked(oh, th, flags, dkeys, nr, NULL, NULL, 0));
}

int
daos_obj_punch_akeys(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey,
		     unsigned nr, d_iov_t *akeys, void *ev)
{
	MOCK_ENTER_TX("daos_obj_punch_akeys", th);
	if (ev || !nr || !akeys || !dkey)
		return -DER_INVAL;
	LOCKED(punch_locked(oh, th, flags, NULL, 0, dkey, akeys, nr));
}

static int
cmp_key(const void *x, const void *y)
{
	const struct rec *a = *(struct rec *const *)x, *b = *(struct rec *const *)y;

	return mock_key_order(a->dkey, a->dlen, b->dkey, b->dlen);
}

/* List distinct dkeys (dkey == NULL) or the akeys of a dkey (stored in the
 * dkey field of a temporary copy for sorting). */
static int
list_locked(daos_handle_t oh, daos_handle_t th, d_iov_t *dkey, uint32_t *nr, daos_key_desc_t *kds,
	    d_sg_list_t *sgl, daos_anchor_t *anchor)
{
	struct objh   *o;
	const uint8_t *d = NULL;
	size_t         dl = 0;
	int            rc = data_check(oh, th, 0, &o);

	if (rc)
		return rc;
	if (!nr || !kds || !sgl || !anchor || sgl->sg_nr != 1)
		return -DER_INVAL;
	if (dkey && (rc = key_of(dkey, dkey_int(o->hi), &d, &dl)))
		return rc;
	size_t cap = sgl->sg_iovs[0].iov_buf_len;
	pthread_mutex_lock(&list_lock);
	int attaches = mock_class_is_ec((o->hi >> 48) & 0xff) && (!dkey || list_ec_akeys);
	list_in_tx += th.cookie != 0;
	pthread_mutex_unlock(&list_lock);
	if ((rc = mock_list_begin(anchor, attaches, 0)))
		return rc;
	if (key2big_times > 0) {
		key2big_times--;
		kds[0].kd_key_len = key2big_report < 0 ? cap : (uint64_t)key2big_report;
		*nr               = 0;
		return -DER_KEY2BIG;
	}
	static struct rec  tmp[MAX_RECS];
	static struct rec *ptrs[MAX_RECS];
	size_t             n = 0;
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (!r->used || r->dead || r->cont != o->cont || r->lo != o->lo || r->hi != o->hi)
			continue;
		if (r->tx)
			continue;
		if (d && (r->dlen != dl || memcmp(r->dkey, d, dl)))
			continue;
		/* Where a dkey has one value, the servers look for records on the array
		 * types and for a single value on the others. */
		if (d && one_value(o->hi) && r->single == (otype(o->hi) >= 11))
			continue;
		memset(&tmp[n], 0, sizeof(tmp[n]));
		if (d) {
			memcpy(tmp[n].dkey, r->akey, r->alen);
			tmp[n].dlen = r->alen;
		} else {
			memcpy(tmp[n].dkey, r->dkey, r->dlen);
			tmp[n].dlen = r->dlen;
		}
		ptrs[n] = &tmp[n];
		n++;
	}
	qsort(ptrs, n, sizeof(ptrs[0]), cmp_key);
	size_t u = 0;
	for (size_t i = 0; i < n; i++)
		if (u == 0 || cmp_key(&ptrs[u - 1], &ptrs[i]) != 0)
			ptrs[u++] = ptrs[i];
	static size_t      lens[MAX_RECS];
	static const void *keys[MAX_RECS];
	size_t             first, got, off = 0;
	uint64_t           need;
	for (size_t i = 0; i < u; i++) {
		lens[i] = ptrs[i]->dlen;
		keys[i] = ptrs[i]->dkey;
	}
	if (mock_list_page(anchor, keys, lens, u, *nr, cap, &first, &got, &need)) {
		kds[0].kd_key_len = need;
		*nr               = 0;
		return -DER_KEY2BIG;
	}
	for (size_t i = 0; i < got; i++) {
		struct rec *k = ptrs[first + i];
		memcpy((uint8_t *)sgl->sg_iovs[0].iov_buf + off, k->dkey, k->dlen);
		kds[i].kd_key_len = k->dlen;
		off += k->dlen;
	}
	*nr = (uint32_t)got;
	return 0;
}

int
daos_obj_list_dkey(daos_handle_t oh, daos_handle_t th, uint32_t *nr, daos_key_desc_t *kds,
		   d_sg_list_t *sgl, daos_anchor_t *anchor, void *ev)
{
	MOCK_ENTER_TX("daos_obj_list_dkey", th);
	if (ev)
		return -DER_INVAL;
	LOCKED(list_locked(oh, th, NULL, nr, kds, sgl, anchor));
}

int
daos_obj_list_akey(daos_handle_t oh, daos_handle_t th, d_iov_t *dkey, uint32_t *nr,
		   daos_key_desc_t *kds, d_sg_list_t *sgl, daos_anchor_t *anchor, void *ev)
{
	MOCK_ENTER_TX("daos_obj_list_akey", th);
	if (ev || !dkey)
		return -DER_INVAL;
	LOCKED(list_locked(oh, th, dkey, nr, kds, sgl, anchor));
}

/* A committed record of object o. */
static int
q_rec(const struct objh *o, const struct rec *r)
{
	return r->used && !r->dead && !r->tx && r->cont == o->cont && r->lo == o->lo &&
	       r->hi == o->hi;
}

static int
q_key_is(const uint8_t *k, size_t kl, const uint8_t *want, size_t wl)
{
	return kl == wl && !memcmp(k, want, wl);
}

/* Is there a record with index idx under dkey/akey? */
static int
q_has_idx(const struct objh *o, const uint8_t *d, size_t dl, const uint8_t *a, size_t al,
	  uint64_t idx)
{
	for (int i = 0; i < MAX_RECS; i++) {
		const struct rec *r = &recs[i];
		if (q_rec(o, r) && !r->single && r->idx == idx &&
		    q_key_is(r->dkey, r->dlen, d, dl) && q_key_is(r->akey, r->alen, a, al))
			return 1;
	}
	return 0;
}

/* The run of consecutive record indices around the extreme one of dkey/akey;
 * 0 when the akey holds no record (it is absent or holds a single value). The
 * run joins extents written by separate calls; VOS returns the extent of one
 * stored write. */
static int
q_extent(const struct objh *o, int max, const uint8_t *d, size_t dl, const uint8_t *a, size_t al,
	 daos_recx_t *out)
{
	uint64_t best = 0, lo, hi;
	int      found = 0;

	for (int i = 0; i < MAX_RECS; i++) {
		const struct rec *r = &recs[i];
		if (!q_rec(o, r) || r->single || !q_key_is(r->dkey, r->dlen, d, dl) ||
		    !q_key_is(r->akey, r->alen, a, al))
			continue;
		if (!found || (max ? r->idx > best : r->idx < best))
			best = r->idx;
		found = 1;
	}
	if (!found)
		return 0;
	lo = hi = best;
	while (lo > 0 && q_has_idx(o, d, dl, a, al, lo - 1))
		lo--;
	while (hi < UINT64_MAX && q_has_idx(o, d, dl, a, al, hi + 1))
		hi++;
	out->rx_idx = lo;
	out->rx_nr  = hi - lo + 1;
	return 1;
}

/* What one dkey answers below the dkey level; 0 when it does not qualify.
 * With GET_AKEY the extreme akey goes to *ak; with GET_RECX the extent to *ext.
 * With both, only the extreme akey is tried: one that holds a single value
 * ends the search in this dkey. A given akey is looked at only with GET_RECX. */
static int
q_below(const struct objh *o, uint64_t flags, const uint8_t *d, size_t dl, const d_iov_t *akey,
	uint64_t *ak, daos_recx_t *ext)
{
	int max = (flags & GET_MAX) != 0, found = 0;

	if (flags & GET_AKEY) {
		uint64_t best = 0;
		for (int i = 0; i < MAX_RECS; i++) {
			const struct rec *r = &recs[i];
			uint64_t          v;
			if (!q_rec(o, r) || r->alen != 8 || !q_key_is(r->dkey, r->dlen, d, dl))
				continue;
			memcpy(&v, r->akey, 8);
			if (!found || (max ? v > best : v < best))
				best = v;
			found = 1;
		}
		if (!found)
			return 0;
		*ak = best;
		if (flags & GET_RECX)
			return q_extent(o, max, d, dl, (const uint8_t *)&best, 8, ext);
		return 1;
	}
	if (flags & GET_RECX) {
		const uint8_t *a  = akey->iov_buf;
		size_t         al = akey->iov_len;
		kept_akey(o->hi, &a, &al);
		return q_extent(o, max, d, dl, a, al, ext);
	}
	for (int i = 0; i < MAX_RECS; i++)
		if (q_rec(o, &recs[i]) && q_key_is(recs[i].dkey, recs[i].dlen, d, dl))
			return 1;
	return 0;
}

/*
 * daos_obj_query_key, answered as libdaos answers a replicated object that is
 * asked shard by shard. Nothing found is success: a dkey that was looked for
 * keeps length 0, an extent that was asked for stays zero, and no key storage
 * is written. A found dkey is written with length 8. An akey that is looked
 * for under a given dkey is not written back. Key bytes are written only for
 * a level that was looked for.
 */
static int
query_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey, d_iov_t *akey,
	     daos_recx_t *recx)
{
	struct objh *o;
	int          rc  = data_check(oh, th, 0, &o);
	int          max = (flags & GET_MAX) != 0, min = (flags & GET_MIN) != 0;
	int          qd = (flags & GET_DKEY) != 0, qa = (flags & GET_AKEY) != 0;
	int          qr = (flags & GET_RECX) != 0;
	uint64_t     ak = 0;
	daos_recx_t  ext = {0, 0};

	if (rc)
		return rc;
	if (!dkey || max == min || !(qd || qa || qr) || ((qa || qr) && !akey) || (qr && !recx) ||
	    (qd && !dkey_int(o->hi)) || (qa && !akey_int(o->hi)))
		return -DER_INVAL;
	if ((qd && (!dkey->iov_buf || dkey->iov_buf_len < 8)) ||
	    (qa && (!akey->iov_buf || akey->iov_buf_len < 8)))
		return -DER_INVAL;
	if (!qd && (!dkey->iov_buf || !dkey->iov_len || dkey->iov_len > MAX_KEY ||
		    (dkey_int(o->hi) && dkey->iov_len != 8)))
		return -DER_INVAL;
	if (qr && !qa &&
	    (!akey->iov_buf || !akey->iov_len || akey->iov_len > MAX_KEY ||
	     (akey_int(o->hi) && akey->iov_len != 8)))
		return -DER_INVAL;
	if (qr)
		recx->rx_idx = recx->rx_nr = 0;
	if (!qd) {
		if (q_below(o, flags, dkey->iov_buf, dkey->iov_len, akey, &ak, &ext) && qr)
			*recx = ext;
		return 0;
	}
	dkey->iov_len = 0;
	/* dkeys from the extreme one inwards */
	uint64_t last = 0;
	for (int first = 1;; first = 0) {
		uint64_t best  = 0;
		int      found = 0;
		for (int i = 0; i < MAX_RECS; i++) {
			const struct rec *r = &recs[i];
			uint64_t          v;
			if (!q_rec(o, r) || r->dlen != 8)
				continue;
			memcpy(&v, r->dkey, 8);
			if (!first && (max ? v >= last : v <= last))
				continue;
			if (!found || (max ? v > best : v < best))
				best = v;
			found = 1;
		}
		if (!found)
			return 0;
		if (q_below(o, flags, (const uint8_t *)&best, 8, akey, &ak, &ext)) {
			memcpy(dkey->iov_buf, &best, 8);
			dkey->iov_len = 8;
			if (qa) {
				memcpy(akey->iov_buf, &ak, 8);
				akey->iov_len = 8;
			}
			if (qr)
				*recx = ext;
			return 0;
		}
		last = best;
	}
}

/* What the last daos_obj_query_key was called with: the flags and, for the
 * dkey and then the akey, the buffer address, iov_len and iov_buf_len. */
static uint64_t last_query[7];

void
mock_last_query(uint64_t *out)
{
	pthread_mutex_lock(&lock);
	memcpy(out, last_query, sizeof(last_query));
	pthread_mutex_unlock(&lock);
}

int
daos_obj_query_key(daos_handle_t oh, daos_handle_t th, uint64_t flags, d_iov_t *dkey,
		   d_iov_t *akey, daos_recx_t *recx, void *ev)
{
	MOCK_ENTER_TX("daos_obj_query_key", th);
	if (ev)
		return -DER_INVAL;
	pthread_mutex_lock(&lock);
	last_query[0] = flags;
	last_query[1] = dkey ? (uint64_t)(uintptr_t)dkey->iov_buf : 0;
	last_query[2] = dkey ? dkey->iov_len : 0;
	last_query[3] = dkey ? dkey->iov_buf_len : 0;
	last_query[4] = akey ? (uint64_t)(uintptr_t)akey->iov_buf : 0;
	last_query[5] = akey ? akey->iov_len : 0;
	last_query[6] = akey ? akey->iov_buf_len : 0;
	pthread_mutex_unlock(&lock);
	LOCKED(query_locked(oh, th, flags, dkey, akey, recx));
}

#ifndef NO_KV
int
daos_kv_open(daos_handle_t coh, daos_obj_id_t oid, unsigned mode, daos_handle_t *oh, void *ev)
{
	MOCK_ENTER("daos_kv_open");
	if (ev || !oh || otype(oid.hi) < 8 || otype(oid.hi) > 10)
		return -DER_INVAL;
	LOCKED(obj_open_kind(coh, oid, mode, oh, K_KV, 0, 0));
}

int
daos_kv_close(daos_handle_t oh, void *ev)
{
	MOCK_ENTER("daos_kv_close");
	if (ev)
		return -DER_INVAL;
	LOCKED(obj_close_kind(oh, K_KV));
}

int
daos_kv_destroy(daos_handle_t oh, daos_handle_t th, void *ev)
{
	MOCK_ENTER_TX("daos_kv_destroy", th);
	if (ev)
		return -DER_INVAL;
	LOCKED(punch_locked(oh, th, 0, NULL, 0, NULL, NULL, 0));
}

int mock_event_submit(const char *name, void *ev, int is_errno, int (*run)(void *arg, int go),
		      void *arg);

static int kv_put_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, const char *key,
			 uint64_t size, const void *buf);
static int kv_get_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, const char *key,
			 uint64_t *size, void *buf);
static int kv_remove_locked(daos_handle_t oh, daos_handle_t th, const char *key);

enum kv_op { KV_GET, KV_PUT, KV_REMOVE };

/* A KV call made with an event: what its completion needs. The key, the
 * size and the buffer are followed when it completes, not copied now, as
 * the library reads the key until the operation completed. */
struct kv_req {
	enum kv_op    op;
	daos_handle_t oh;
	const char   *key;
	uint64_t     *size;
	uint64_t      len;
	void         *buf;
};

static int
kv_run(void *arg, int go)
{
	struct kv_req *r  = arg;
	int            rc = 0;

	if (go) {
		pthread_mutex_lock(&lock);
		switch (r->op) {
		case KV_GET:
			rc = kv_get_locked(r->oh, (daos_handle_t){0}, 0, r->key, r->size, r->buf);
			break;
		case KV_PUT:
			rc = kv_put_locked(r->oh, (daos_handle_t){0}, 0, r->key, r->len, r->buf);
			break;
		case KV_REMOVE:
			rc = kv_remove_locked(r->oh, (daos_handle_t){0}, r->key);
			break;
		}
		pthread_mutex_unlock(&lock);
	}
	free(r);
	return rc;
}

/* The crate submits without a transaction and without flags; a call with
 * either is refused. */
static int
kv_submit(const char *name, enum kv_op op, daos_handle_t oh, daos_handle_t th, uint64_t flags,
	  const char *key, uint64_t *size, uint64_t len, void *buf, void *ev)
{
	struct kv_req *r;

	if (th.cookie || flags || !key || (op == KV_GET && !size))
		return -DER_INVAL;
	r = calloc(1, sizeof(*r));
	if (!r)
		return -DER_NOMEM;
	r->op   = op;
	r->oh   = oh;
	r->key  = key;
	r->size = size;
	r->len  = len;
	r->buf  = buf;
	return mock_event_submit(name, ev, 0, kv_run, r);
}

static int
kv_put_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, const char *key, uint64_t size,
	      const void *buf)
{
	struct objh *o;
	int          rc = data_check(oh, th, 1, &o);

	if (rc)
		return rc;
	if (!key || !key[0] || strlen(key) > MAX_KEY)
		return -DER_INVAL;
	/* The servers look at the kind of the value under the key first and refuse to
	 * replace records: here, or at the commit. */
	if (!th.cookie && refused(o->cont, o->lo, o->hi, (const uint8_t *)key, strlen(key),
				  (const uint8_t *)"0", 1, KEY_SINGLE, 0))
		return -DER_NO_PERM;
	if ((flags & COND_DKEY_INS) &&
	    r_committed(o->cont, o->lo, o->hi, (const uint8_t *)key, strlen(key), NULL, 0))
		return -DER_EXIST;
	return r_put(o->cont, o->lo, o->hi, (const uint8_t *)key, strlen(key), (const uint8_t *)"0", 1,
		     1, 0, 0, buf, size, th.cookie, 0);
}

static uint64_t last_put_flags;

/* The flags of the last daos_kv_put. */
uint64_t
mock_last_put_flags(void)
{
	pthread_mutex_lock(&lock);
	uint64_t flags = last_put_flags;
	pthread_mutex_unlock(&lock);
	return flags;
}

int
daos_kv_put(daos_handle_t oh, daos_handle_t th, uint64_t flags, const char *key, uint64_t size,
	    const void *buf, void *ev)
{
	MOCK_ENTER_TX("daos_kv_put", th);
	pthread_mutex_lock(&lock);
	last_put_flags = flags;
	pthread_mutex_unlock(&lock);
	if (ev)
		return kv_submit("daos_kv_put", KV_PUT, oh, th, flags, key, NULL, size, (void *)buf,
				 ev);
	LOCKED(kv_put_locked(oh, th, flags, key, size, buf));
}

static int
kv_get_locked(daos_handle_t oh, daos_handle_t th, uint64_t flags, const char *key, uint64_t *size,
	      void *buf)
{
	struct objh *o;
	int          rc = data_check(oh, th, 0, &o);

	if (rc)
		return rc;
	if (!key || !size)
		return -DER_INVAL;
	struct rec *r = r_find(o->cont, o->lo, o->hi, (const uint8_t *)key, strlen(key),
			       (const uint8_t *)"0", 1, 1, 0);
	/* DAOS_COND_KEY_GET */
	if ((flags & COND_DKEY_GET) && !r)
		return -DER_NONEXIST;
	uint64_t cap = *size;
	*size        = r ? r->vlen : 0;
	if (!buf || cap == 0 || !r)
		return 0;
	if (r->vlen > cap)
		return -DER_REC2BIG;
	memcpy(buf, r->val, r->vlen);
	return 0;
}

int
daos_kv_get(daos_handle_t oh, daos_handle_t th, uint64_t flags, const char *key, uint64_t *size,
	    void *buf, void *ev)
{
	MOCK_ENTER_TX("daos_kv_get", th);
	if (ev)
		return kv_submit("daos_kv_get", KV_GET, oh, th, flags, key, size, 0, buf, ev);
	LOCKED(kv_get_locked(oh, th, flags, key, size, buf));
}

static int
kv_remove_locked(daos_handle_t oh, daos_handle_t th, const char *key)
{
	struct objh *o;
	int          rc = data_check(oh, th, 1, &o);

	if (rc)
		return rc;
	if (!key || !key[0] || strlen(key) > MAX_KEY)
		return -DER_INVAL;
	r_punch(o->cont, o->lo, o->hi, (const uint8_t *)key, strlen(key), NULL, 0, th.cookie);
	return 0;
}

int
daos_kv_remove(daos_handle_t oh, daos_handle_t th, uint64_t flags, const char *key, void *ev)
{
	MOCK_ENTER_TX("daos_kv_remove", th);
	if (ev)
		return kv_submit("daos_kv_remove", KV_REMOVE, oh, th, flags, key, NULL, 0, NULL, ev);
	(void)flags;
	LOCKED(kv_remove_locked(oh, th, key));
}

int
daos_kv_list(daos_handle_t oh, daos_handle_t th, uint32_t *nr, daos_key_desc_t *kds,
	     d_sg_list_t *sgl, daos_anchor_t *anchor, void *ev)
{
	MOCK_ENTER_TX("daos_kv_list", th);
	if (ev)
		return -DER_INVAL;
	LOCKED(list_locked(oh, th, NULL, nr, kds, sgl, anchor));
}
#endif /* NO_KV */

#ifndef NO_ARRAY
/* The array record a write in transaction tx builds on: its own pending one,
 * else the committed one; NULL when a pending delete marker hides it. */
static struct rec *
r_held(int cont, uint64_t lo, uint64_t hi, const uint8_t *d, size_t dl, const uint8_t *a,
       size_t al, uint64_t idx, uint64_t tx)
{
	for (int i = 0; tx && i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (r->used && r->tx == tx && r->cont == cont && r->lo == lo && r->hi == hi &&
		    r->dlen == dl && !memcmp(r->dkey, d, dl) && r->alen == al &&
		    !memcmp(r->akey, a, al) && !r->single && r->idx == idx)
			return r->dead ? NULL : r;
	}
	return r_find(cont, lo, hi, d, dl, a, al, 0, idx);
}

/* A record of array o under akey `kind`; '0' holds the cells by index. Records of other
 * dkeys are from calls of the object. */
static int
arr_rec(const struct objh *o, const struct rec *r, char kind)
{
	return r->used && !r->single && r->cont == o->cont && r->lo == o->lo && r->hi == o->hi &&
	       r->dlen == 7 && !memcmp(r->dkey, "__array", 7) && r->alen == 1 &&
	       r->akey[0] == kind;
}

/* The answer of the servers to a cell of the size of array o: the first cell fixed the size,
 * also when it has gone since. In a transaction it comes at the commit. */
static int
arr_refused(const struct objh *o)
{
	return refused(o->cont, o->lo, o->hi, (const uint8_t *)"__array", 7, (const uint8_t *)"0", 1,
		       KEY_RECORDS, o->cell);
}

/* A committed cell of array o. */
static int
arr_cell(const struct objh *o, const struct rec *r)
{
	return arr_rec(o, r, '0') && !r->dead && !r->tx;
}

/* Drop the records [start, start + len) of array o under akey `kind`: at
 * once without a transaction; in transaction tx its own pending records go
 * now and every committed one gets a delete marker that the commit applies. */
static void
arr_drop(struct objh *o, uint64_t tx, char kind, uint64_t start, uint64_t len)
{
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (arr_rec(o, r, kind) && r->idx >= start && r->idx - start < len && r->tx == tx)
			r_drop(r);
	}
	if (!tx)
		return;
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (arr_rec(o, r, kind) && r->idx >= start && r->idx - start < len && r->tx == 0)
			r_put(r->cont, r->lo, r->hi, r->dkey, r->dlen, r->akey, r->alen, 0, r->idx,
			      r->rsize, NULL, 0, tx, 1);
	}
}

/* Room for `more` chunk entries, made before a change. */
static int
marks_room(size_t more)
{
	if (nmarks + more <= cap_marks)
		return 0;
	size_t cap = cap_marks ? cap_marks : 64;
	while (cap < nmarks + more)
		cap *= 2;
	struct mark *m = realloc(marks, cap * sizeof(*m));
	if (!m)
		return -DER_NOMEM;
	marks     = m;
	cap_marks = cap;
	return 0;
}

/* Set the entry of chunk c of array o for transaction tx: listed, or (dead)
 * punched as a whole. marks_room() made room for it before. */
static void
mark_put(struct objh *o, uint64_t tx, uint64_t c, int dead)
{
	struct mark *k = mark_find(o->cont, o->lo, o->hi, c, tx);

	if (!k) {
		if (nmarks == cap_marks)
			abort();
		k       = &marks[nmarks++];
		k->cont = o->cont;
		k->lo   = o->lo;
		k->hi   = o->hi;
		k->c    = c;
		k->tx   = tx;
	}
	k->dead = dead;
}

/* Mark chunk c of array o as listed, with transaction tx. */
static void
arr_mark(struct objh *o, uint64_t tx, uint64_t c)
{
	mark_put(o, tx, c, 0);
}

/* Punch chunk c of array o as a whole, with transaction tx: at once without
 * one, else at its commit. */
static void
arr_unmark(struct objh *o, uint64_t tx, uint64_t c)
{
	struct mark *k = mark_find(o->cont, o->lo, o->hi, c, 0);

	if (tx) {
		mark_put(o, tx, c, 1);
	} else if (k) {
		k->tx = UINT64_MAX;
		marks_compact();
	}
}

/* Committed chunk entries of array o. */
static size_t
arr_listed(const struct objh *o, uint64_t *out)
{
	size_t n = 0;

	for (size_t i = 0; i < nmarks; i++)
		if (marks[i].cont == o->cont && marks[i].lo == o->lo && marks[i].hi == o->hi &&
		    !marks[i].tx && !marks[i].dead) {
			if (out)
				out[n] = marks[i].c;
			n++;
		}
	return n;
}

/* Room in the table for one more change, made before the change. */
static int
arr_room(void)
{
	if (npends < cap_pends)
		return 0;
	size_t       cap = cap_pends ? 2 * cap_pends : 16;
	struct pend *p   = realloc(pends, cap * sizeof(*p));
	if (!p)
		return -DER_NOMEM;
	pends     = p;
	cap_pends = cap;
	return 0;
}

/* Record a change of array o by transaction tx for its commit, once the
 * change was made; arr_room() made room for it before. */
static void
arr_pend(struct objh *o, uint64_t tx, int destroy)
{
	for (size_t i = 0; i < npends; i++)
		if (pends[i].tx == tx && pends[i].cont == o->cont && pends[i].lo == o->lo &&
		    pends[i].hi == o->hi && pends[i].destroy == destroy)
			return;
	if (npends == cap_pends)
		abort();
	pends[npends++] = (struct pend){
	    .tx = tx, .cont = o->cont, .lo = o->lo, .hi = o->hi, .destroy = destroy};
}

static int
array_create_locked(daos_handle_t coh, daos_obj_id_t oid, uint64_t cell, uint64_t chunk,
		    daos_handle_t *oh)
{
	struct handle *c = c_live(coh.cookie);

	if (!c)
		return -DER_NO_HDL;
	if (otype(oid.hi) != 11 || !cell || !chunk)
		return -DER_INVAL;
	/* As in libdaos the object is opened first, and not for writing in a
	 * container that is open for reading. */
	int rc = obj_open_kind(coh, oid, OO_RW, oh, K_ARRAY, cell, chunk);
	if (rc)
		return rc;
	struct arrmeta *m = a_find(c->cont, oid.lo, oid.hi, 1);
	if (m->cell) {
		o_find(oh->cookie)->used = 0;
		c->users--;
		return -DER_EXIST;
	}
	m->cell  = cell;
	m->chunk = chunk;
	return 0;
}

int
daos_array_create(daos_handle_t coh, daos_obj_id_t oid, daos_handle_t th, uint64_t cell,
		  uint64_t chunk, daos_handle_t *oh, void *ev)
{
	MOCK_ENTER("daos_array_create");
	if (ev || !oh)
		return -DER_INVAL;
	/* The servers can let two transactions create the same array. */
	if (th.cookie) {
		fprintf(stderr, "daos_array_create: called in a transaction\n");
		abort();
	}
	LOCKED(array_create_locked(coh, oid, cell, chunk, oh));
}

static int
array_open_locked(daos_handle_t coh, daos_obj_id_t oid, unsigned mode, uint64_t *cell,
		  uint64_t *chunk, daos_handle_t *oh)
{
	struct handle *c = c_live(coh.cookie);

	if (!c)
		return -DER_NO_HDL;
	if (otype(oid.hi) != 11)
		return -DER_INVAL;
	struct arrmeta *m = a_find(c->cont, oid.lo, oid.hi, 0);
	if (!m || !m->cell)
		return -DER_NONEXIST;
	*cell  = m->cell;
	*chunk = m->chunk;
	return obj_open_kind(coh, oid, mode, oh, K_ARRAY, m->cell, m->chunk);
}

int
daos_array_open(daos_handle_t coh, daos_obj_id_t oid, daos_handle_t th, unsigned mode,
		uint64_t *cell, uint64_t *chunk, daos_handle_t *oh, void *ev)
{
	(void)th;
	MOCK_ENTER("daos_array_open");
	if (ev || !oh || !cell || !chunk)
		return -DER_INVAL;
	LOCKED(array_open_locked(coh, oid, mode, cell, chunk, oh));
}

int
daos_array_open_with_attr(daos_handle_t coh, daos_obj_id_t oid, daos_handle_t th, unsigned mode,
			  uint64_t cell, uint64_t chunk, daos_handle_t *oh, void *ev)
{
	(void)th;
	MOCK_ENTER("daos_array_open_with_attr");
	if (ev || !oh || !cell || (otype(oid.hi) != 12 && otype(oid.hi) != 13))
		return -DER_INVAL;
	LOCKED(obj_open_kind(coh, oid, mode, oh, K_ARRAY, cell, chunk));
}

int
daos_array_close(daos_handle_t oh, void *ev)
{
	MOCK_ENTER("daos_array_close");
	if (ev)
		return -DER_INVAL;
	LOCKED(obj_close_kind(oh, K_ARRAY));
}

/* The size as libdaos reads it: the end of the last committed cell (a key
 * query passes over holes). */
static uint64_t
array_size_of(struct objh *o)
{
	uint64_t size = 0;

	for (int i = 0; i < MAX_RECS; i++)
		if (arr_cell(o, &recs[i]) && recs[i].idx + 1 > size)
			size = recs[i].idx + 1;
	return size;
}

static int
array_io_locked(daos_handle_t oh, daos_handle_t th, daos_array_iod_t *iod, d_sg_list_t *sgl,
		int write)
{
	struct objh *o;
	int          rc = data_check(oh, th, write, &o);
	uint64_t     limit = 0;
	int          partial, partial_rc = 0;

	if (rc)
		return rc;
	if (o->kind != K_ARRAY || !iod || !sgl || sgl->sg_nr != 1)
		return -DER_INVAL;
	if (iod->arr_nr == 0) {
		fprintf(stderr, "array call with arr_nr == 0\n");
		abort();
	}
	int             byte = otype(o->hi) == 13;
	struct arrmeta *m    = a_find(o->cont, o->lo, o->hi, 1);
	uint8_t        *buf  = sgl->sg_iovs[0].iov_buf;
	uint64_t        off = 0, nread = 0, nshort = 0, size = array_size_of(o), cells = 0;
	uint64_t        marked = UINT64_MAX;
	/* The whole request is checked before a byte is moved. */
	for (uint64_t k = 0; k < iod->arr_nr; k++)
		cells += iod->arr_rgs[k].rg_len;
	if (cells * o->cell > sgl->sg_iovs[0].iov_buf_len)
		return -DER_INVAL;
	if (write && cells && !th.cookie && (rc = arr_refused(o)))
		return rc;
	/* A cell keeps the size of the handle that wrote it. A handle opened with
	 * another cell size does not read it. */
	for (int i = 0; i < MAX_RECS && !write; i++) {
		struct rec *r = &recs[i];
		if (!arr_rec(o, r, '0') || r->dead || r->rsize == o->cell || r->tx)
			continue;
		for (uint64_t k = 0; k < iod->arr_nr; k++)
			if (r->idx >= iod->arr_rgs[k].rg_idx &&
			    r->idx - iod->arr_rgs[k].rg_idx < iod->arr_rgs[k].rg_len)
				return -DER_INVAL;
	}
	/* A partial failure handles only the leading `limit` bytes. */
	partial = partial_take_locked(write ? "daos_array_write" : "daos_array_read", &limit,
				      &partial_rc);
	if (!partial)
		limit = cells * o->cell;
	for (uint64_t k = 0; k < iod->arr_nr; k++)
		for (uint64_t j = 0; j < iod->arr_rgs[k].rg_len; j++) {
			uint64_t idx  = iod->arr_rgs[k].rg_idx + j;
			uint64_t at   = off * o->cell;
			uint64_t take = at >= limit ? 0 : limit - at;
			if (take > o->cell)
				take = o->cell;
			if (take == 0)
				goto done;
			if (write) {
				if (th.cookie && (rc = arr_room()))
					return rc;
				if ((rc = marks_room(1)))
					return rc;
				/* A cell that gets only some of its bytes keeps the others:
				 * what it held, or zero. */
				struct rec *r    = r_held(o->cont, o->lo, o->hi, (const uint8_t *)"__array",
							  7, (const uint8_t *)"0", 1, idx, th.cookie);
				uint8_t    *cell = calloc(1, o->cell);
				if (!cell)
					return -DER_NOMEM;
				if (r && r->rsize == o->cell)
					memcpy(cell, r->val, o->cell);
				memcpy(cell, buf + at, take);
				rc = r_put(o->cont, o->lo, o->hi, (const uint8_t *)"__array", 7,
					   (const uint8_t *)"0", 1, 0, idx, o->cell, cell, o->cell, th.cookie,
					   0);
				free(cell);
				if (rc)
					return rc;
				/* The mark is set once while the same chunk is written in a row. */
				if (idx / (o->chunk ? o->chunk : 1) != marked) {
					marked = idx / (o->chunk ? o->chunk : 1);
					arr_mark(o, th.cookie, marked);
				}
				if (th.cookie)
					arr_pend(o, th.cookie, 0);
				else
					m->epoch = ++epoch_now;
			} else {
				struct rec *r = r_find(o->cont, o->lo, o->hi, (const uint8_t *)"__array",
						       7, (const uint8_t *)"0", 1, 0, idx);
				if (r)
					memcpy(buf + at, r->val, take);
				else if (byte && idx < size)
					memset(buf + at, 0, take);
				if (idx < size)
					nread++;
				else
					nshort++;
			}
			off++;
		}
done:
	if (partial) {
		/* DER_TX_RESTART leaves the transaction waiting for a restart. */
		struct txh *t = th.cookie ? t_find(th.cookie) : NULL;
		if (t && partial_rc == -DER_TX_RESTART && t->status == TXS_OPEN)
			t->status = TXS_FAILED;
		return partial_rc;
	}
	if (!write) {
		iod->arr_nr_read       = byte ? nread : 0xdeadbeefdeadbeefull;
		iod->arr_nr_short_read = byte ? nshort : 0xdeadbeefdeadbeefull;
	}
	return 0;
}

int mock_event_submit(const char *name, void *ev, int is_errno, int (*run)(void *arg, int go),
		      void *arg);

/* An array call made with an event: what its completion needs. The iod and
 * the list are followed when it completes, not copied now. */
struct array_req {
	int               write;
	daos_handle_t     oh;
	daos_array_iod_t *iod;
	d_sg_list_t      *sgl;
};

static int
array_run(void *arg, int go)
{
	struct array_req *r  = arg;
	int               rc = 0;

	if (go) {
		pthread_mutex_lock(&lock);
		rc = array_io_locked(r->oh, (daos_handle_t){0}, r->iod, r->sgl, r->write);
		pthread_mutex_unlock(&lock);
	}
	free(r);
	return rc;
}

/* The crate submits without a transaction; a call with one is refused. */
static int
array_submit(int write, daos_handle_t oh, daos_handle_t th, daos_array_iod_t *iod,
	     d_sg_list_t *sgl, void *ev)
{
	struct array_req *r;

	if (th.cookie || !iod || !sgl)
		return -DER_INVAL;
	r = calloc(1, sizeof(*r));
	if (!r)
		return -DER_NOMEM;
	r->write = write;
	r->oh    = oh;
	r->iod   = iod;
	r->sgl   = sgl;
	return mock_event_submit(write ? "daos_array_write" : "daos_array_read", ev, 0, array_run,
				 r);
}

int
daos_array_read(daos_handle_t oh, daos_handle_t th, daos_array_iod_t *iod, d_sg_list_t *sgl,
		void *ev)
{
	MOCK_ENTER_TX("daos_array_read", th);
	if (ev)
		return array_submit(0, oh, th, iod, sgl, ev);
	LOCKED(array_io_locked(oh, th, iod, sgl, 0));
}

int
daos_array_write(daos_handle_t oh, daos_handle_t th, daos_array_iod_t *iod, d_sg_list_t *sgl,
		 void *ev)
{
	MOCK_ENTER_TX("daos_array_write", th);
	if (ev)
		return array_submit(1, oh, th, iod, sgl, ev);
	LOCKED(array_io_locked(oh, th, iod, sgl, 1));
}

static int
array_size_locked(daos_handle_t oh, daos_handle_t th, uint64_t *get, uint64_t set, int setting,
		  daos_array_stbuf_t *st)
{
	struct objh *o;
	int          rc = data_check(oh, th, setting, &o);

	if (rc)
		return rc;
	if (o->kind != K_ARRAY)
		return -DER_INVAL;
	struct arrmeta *m = a_find(o->cont, o->lo, o->hi, 1);
	if (setting) {
		uint64_t chunk = o->chunk ? o->chunk : 1, last = set ? (set - 1) / chunk : 0;
		/* Room for every change, and the list of chunks a read sees, come
		 * before the first change. */
		size_t    n      = arr_listed(o, NULL);
		uint64_t *listed = n ? malloc(n * sizeof(*listed)) : NULL;
		if (n && !listed)
			return -DER_NOMEM;
		if ((th.cookie && (rc = arr_room())) || (rc = marks_room(n + 1))) {
			free(listed);
			return rc;
		}
		arr_listed(o, listed);
		/* The zero cell for a new end comes first: it is written unless a
		 * read finds one there, and nothing has changed when that fails. */
		if (set && !r_find(o->cont, o->lo, o->hi, (const uint8_t *)"__array", 7,
				   (const uint8_t *)"0", 1, 0, set - 1)) {
			if ((!th.cookie && (rc = arr_refused(o))) ||
			    (rc = r_put(o->cont, o->lo, o->hi, (const uint8_t *)"__array", 7,
					(const uint8_t *)"0", 1, 0, set - 1, o->cell, NULL, o->cell,
					th.cookie, 0))) {
				free(listed);
				return rc;
			}
			arr_mark(o, th.cookie, last);
		}
		/* As libdaos does it: it lists the chunks a read sees. The first
		 * chunk and the chunk of the new end lose their cells from the new
		 * end on and stay listed; every listed chunk after them is punched
		 * as a whole. A chunk only this transaction wrote is not listed. */
		for (size_t k = 0; k < n; k++) {
			/* The last chunk can end at 2^64, so its end is not computed. */
			uint64_t c = listed[k], kept = c * chunk < set ? set - c * chunk : 0;
			if (kept < chunk)
				arr_drop(o, th.cookie, '0', c * chunk + kept, chunk - kept);
			if (c > 0 && (!set || c > last))
				arr_unmark(o, th.cookie, c);
		}
		free(listed);
		if (th.cookie)
			arr_pend(o, th.cookie, 0);
		else
			m->epoch = ++epoch_now;
	}
	if (get)
		*get = array_size_of(o);
	if (st) {
		st->st_size      = array_size_of(o);
		st->st_max_epoch = m->epoch;
	}
	return 0;
}

int
daos_array_get_size(daos_handle_t oh, daos_handle_t th, uint64_t *size, void *ev)
{
	MOCK_ENTER_TX("daos_array_get_size", th);
	if (ev || !size)
		return -DER_INVAL;
	LOCKED(array_size_locked(oh, th, size, 0, 0, NULL));
}

int
daos_array_set_size(daos_handle_t oh, daos_handle_t th, uint64_t size, void *ev)
{
	MOCK_ENTER_TX("daos_array_set_size", th);
	if (ev)
		return -DER_INVAL;
	LOCKED(array_size_locked(oh, th, NULL, size, 1, NULL));
}

int
daos_array_stat(daos_handle_t oh, daos_handle_t th, daos_array_stbuf_t *st, void *ev)
{
	MOCK_ENTER_TX("daos_array_stat", th);
	if (ev || !st)
		return -DER_INVAL;
	LOCKED(array_size_locked(oh, th, NULL, 0, 0, st));
}

static int
array_punch_locked(daos_handle_t oh, daos_handle_t th, daos_array_iod_t *iod)
{
	struct objh *o;
	int          rc = data_check(oh, th, 1, &o);

	if (rc)
		return rc;
	if (!iod || iod->arr_nr == 0) {
		fprintf(stderr, "array punch with arr_nr == 0\n");
		abort();
	}
	if (th.cookie && (rc = arr_room()))
		return rc;
	for (uint64_t k = 0; k < iod->arr_nr; k++)
		arr_drop(o, th.cookie, '0', iod->arr_rgs[k].rg_idx, iod->arr_rgs[k].rg_len);
	if (th.cookie)
		arr_pend(o, th.cookie, 0);
	else
		a_find(o->cont, o->lo, o->hi, 1)->epoch = ++epoch_now;
	return 0;
}

int
daos_array_punch(daos_handle_t oh, daos_handle_t th, daos_array_iod_t *iod, void *ev)
{
	MOCK_ENTER_TX("daos_array_punch", th);
	if (ev)
		return -DER_INVAL;
	LOCKED(array_punch_locked(oh, th, iod));
}

static int
array_destroy_locked(daos_handle_t oh, daos_handle_t th)
{
	struct objh *o;
	int          rc = data_check(oh, th, 1, &o);

	if (rc)
		return rc;
	/* An object punch: in a transaction the data and the metadata go at
	 * its commit. */
	size_t n = arr_listed(o, NULL);
	if ((th.cookie && (rc = arr_room())) || (rc = marks_room(n)))
		return rc;
	uint64_t *listed = n ? malloc(n * sizeof(*listed)) : NULL;
	if (n && !listed)
		return -DER_NOMEM;
	arr_listed(o, listed);
	if (th.cookie)
		arr_pend(o, th.cookie, 1);
	r_punch(o->cont, o->lo, o->hi, NULL, 0, NULL, 0, th.cookie);
	for (size_t k = 0; k < n; k++)
		arr_unmark(o, th.cookie, listed[k]);
	free(listed);
	/* Chunks only this transaction wrote go with the object too. */
	for (size_t i = 0; th.cookie && i < nmarks; i++)
		if (marks[i].tx == th.cookie && marks[i].cont == o->cont && marks[i].lo == o->lo &&
		    marks[i].hi == o->hi)
			marks[i].dead = 1;
	struct arrmeta *m = a_find(o->cont, o->lo, o->hi, 0);
	if (m && !th.cookie)
		m->used = 0;
	return 0;
}

int
daos_array_destroy(daos_handle_t oh, daos_handle_t th, void *ev)
{
	MOCK_ENTER_TX("daos_array_destroy", th);
	if (ev)
		return -DER_INVAL;
	LOCKED(array_destroy_locked(oh, th));
}
#endif /* NO_ARRAY */

static int
tx_open_locked(daos_handle_t coh, uint64_t flags, uint64_t snap, daos_handle_t *th)
{
	struct handle *c = h_find(coh.cookie, H_CONT);

	if (!c)
		return -DER_NO_HDL;
	for (int i = 0; i < MAX_TXS; i++)
		if (!txs[i].used) {
			memset(&txs[i], 0, sizeof(txs[i]));
			txs[i].used   = 1;
			txs[i].cookie = TX_BASE + next_cookie++;
			txs[i].cont   = c->cont;
			txs[i].ro     = (flags & TF_RDONLY) || snap;
			txs[i].snap   = snap;
			th->cookie    = txs[i].cookie;
			return 0;
		}
	abort();
}

int
daos_tx_open(daos_handle_t coh, daos_handle_t *th, uint64_t flags, void *ev)
{
	MOCK_ENTER("daos_tx_open");
	if (flags & TF_ZERO_COPY) {
		fprintf(stderr, "daos_tx_open: DAOS_TF_ZERO_COPY must never be passed\n");
		abort();
	}
	if (ev || !th)
		return -DER_INVAL;
	LOCKED(tx_open_locked(coh, flags, 0, th));
}

int
daos_tx_open_snap(daos_handle_t coh, uint64_t epoch, daos_handle_t *th, void *ev)
{
	MOCK_ENTER("daos_tx_open_snap");
	if (ev || !th || !epoch)
		return -DER_INVAL;
	LOCKED(tx_open_locked(coh, 0, epoch, th));
}

/* The chunk entries of transaction tx: applied (commit) or dropped. */
static void
marks_end(uint64_t tx, int commit)
{
	for (size_t i = 0; i < nmarks; i++) {
		struct mark *k = &marks[i];
		if (k->tx != tx)
			continue;
		struct mark *old = commit ? mark_find(k->cont, k->lo, k->hi, k->c, 0) : NULL;
		if (old)
			old->tx = UINT64_MAX;
		if (commit && !k->dead)
			k->tx = 0;
		else
			k->tx = UINT64_MAX;
	}
	marks_compact();
}

/* The array changes of transaction tx: applied (commit) or dropped. */
static void
pd_end(uint64_t tx, int commit)
{
	size_t i = 0;

	marks_end(tx, commit);

	while (i < npends) {
		struct pend *p = &pends[i];
		if (p->tx != tx) {
			i++;
			continue;
		}
		struct arrmeta *m = commit ? a_find(p->cont, p->lo, p->hi, 0) : NULL;
		if (m && p->destroy)
			m->used = 0;
		else if (m)
			m->epoch = ++epoch_now;
		pends[i] = pends[--npends];
	}
}

/* The commit of an open transaction fails: its changes are dropped. */
static void
tx_fail_locked(struct txh *t, daos_handle_t th, int rc)
{
	for (int i = 0; i < MAX_RECS; i++)
		if (recs[i].used && recs[i].tx == th.cookie)
			r_drop(&recs[i]);
	keyops_end(th.cookie, 0);
	pd_end(th.cookie, 0);
	t->status = rc == -DER_TX_RESTART ? TXS_FAILED : TXS_ABORTED;
}

/* op: 0 commit, 1 abort, 2 restart, 3 close */
static int
tx_end_locked(daos_handle_t th, int op)
{
	struct txh *t = t_find(th.cookie);

	if (!t)
		return -DER_NO_HDL;
	if (op == 0 && t->owner_set && !pthread_equal(t->owner, pthread_self())) {
		cross_thread++;
		return -DER_INVAL;
	}
	/* State rules of dc_tx_commit, dc_tx_abort and dc_tx_restart_begin. */
	if (op == 0 && t->status == TXS_COMMITTED)
		return -DER_ALREADY;
	if (op == 1 && t->status == TXS_ABORTED)
		return -DER_ALREADY;
	if ((op == 0 || op == 1) && t->status != TXS_OPEN)
		return -DER_NO_PERM;
	if (op == 2 && t->status != TXS_FAILED)
		return -DER_NO_PERM;
	/* A commit without a request stays in this process. */
	if (op == 0 && t->map && !conts[t->cont].used) {
		tx_fail_locked(t, th, -DER_NO_HDL);
		return -DER_NO_HDL;
	}
	if (op == 0 && old_layout(t)) {
		tx_fail_locked(t, th, -DER_TX_RESTART);
		return -DER_TX_RESTART;
	}
	/* One write that the servers refuse, and nothing of the transaction is stored. */
	int rc = op ? 0 : t->refused ? t->refused : other_kind(th.cookie);
	if (rc) {
		tx_fail_locked(t, th, rc);
		return rc;
	}
	t->refused = 0;
	tx_forget_requests(t);
	keyops_end(th.cookie, op == 0);
	for (int i = 0; i < MAX_RECS; i++) {
		struct rec *r = &recs[i];
		if (!r->used || r->tx != th.cookie)
			continue;
		if (op == 0) {
			struct rec *c =
			    r_find(r->cont, r->lo, r->hi, r->dkey, r->dlen, r->akey, r->alen, r->single,
				   r->idx);
			if (c && c != r)
				r_drop(c);
			if (r->dead)
				r_drop(r);
			else
				r->tx = 0;
		} else {
			r_drop(r);
		}
	}
	pd_end(th.cookie, op == 0);
	if (op == 0)
		t->status = TXS_COMMITTED;
	else if (op == 1)
		t->status = TXS_ABORTED;
	else if (op == 2)
		t->status = TXS_OPEN;
	else {
		free(t->used_lo);
		t->used = 0;
	}
	return 0;
}

/* An injected result of a data call: a restart error ends the run. */
static void
tx_call_failed(daos_handle_t th, int rc)
{
	pthread_mutex_lock(&lock);
	struct txh *t = th.cookie ? t_find(th.cookie) : NULL;
	if (t && rc == -DER_TX_RESTART && t->status == TXS_OPEN)
		tx_fail_locked(t, th, rc);
	pthread_mutex_unlock(&lock);
}

/* An injected commit result: the state change libdaos makes for it. */
static void
tx_commit_failed(daos_handle_t th, int rc)
{
	pthread_mutex_lock(&lock);
	struct txh *t = t_find(th.cookie);
	if (t && rc != 0 && t->status == TXS_OPEN)
		tx_fail_locked(t, th, rc);
	pthread_mutex_unlock(&lock);
}

int
daos_tx_commit(daos_handle_t th, void *ev)
{
	int rc;

	if (mock_enter("daos_tx_commit", &rc)) {
		tx_commit_failed(th, rc);
		return rc;
	}
	if ((rc = event_der()))
		return rc;
	if (ev)
		return -DER_INVAL;
	LOCKED(tx_end_locked(th, 0));
}

int
daos_tx_abort(daos_handle_t th, void *ev)
{
	MOCK_ENTER("daos_tx_abort");
	if (ev)
		return -DER_INVAL;
	LOCKED(tx_end_locked(th, 1));
}

int
daos_tx_restart(daos_handle_t th, void *ev)
{
	MOCK_ENTER("daos_tx_restart");
	if (ev)
		return -DER_INVAL;
	LOCKED(tx_end_locked(th, 2));
}

int
daos_tx_close(daos_handle_t th, void *ev)
{
	MOCK_ENTER("daos_tx_close");
	if (ev)
		return -DER_INVAL;
	LOCKED(tx_end_locked(th, 3));
}

int
daos_tx_hdl2epoch(daos_handle_t th, uint64_t *epoch)
{
	int rc;

	if (mock_enter("daos_tx_hdl2epoch", &rc))
		return rc;
	pthread_mutex_lock(&lock);
	struct txh *t = t_find(th.cookie);
	if (t && epoch)
		*epoch = t->snap ? t->snap : ++epoch_now;
	pthread_mutex_unlock(&lock);
	return t ? 0 : -DER_NO_HDL;
}

/* ------------------------------------------------------------------------ */
/* Event queues and events */

/*
 * daos_event_t as in daos_types.h. The mock writes its own record into the
 * private space of every event it initialised: status, queue cookie, the
 * event's own address, a canary and the pending call. One mutex, eq_lock,
 * guards every queue and event; it is never held while a call runs at its
 * completion, and `lock` is never taken while it is held.
 */
typedef struct {
	int ev_error;
	struct {
		uint64_t space[20];
	} ev_private;
	uint64_t ev_debug;
} daos_event_t;

/* Writes the byte sum of the buffer a completion read (eq_last_sum). */
static uint64_t eq_sum;
static pthread_mutex_t eq_lock = PTHREAD_MUTEX_INITIALIZER;

void
mock_eq_note_sum(uint64_t sum)
{
	pthread_mutex_lock(&eq_lock);
	eq_sum = sum;
	pthread_mutex_unlock(&eq_lock);
}

/* Allocates, frees and reads one byte: the error a memory checker must
 * report. Called only by the case that proves the checker runs. */
static unsigned char *volatile freed_byte;

unsigned char
mock_read_after_free(void)
{
	freed_byte = malloc(1);
	if (!freed_byte)
		abort();
	freed_byte[0] = 1;
	free(freed_byte);
	return freed_byte[0];
}

#ifdef NO_EQ

int
mock_event_submit(const char *name, void *ev, int is_errno, int (*run)(void *arg, int go),
		  void *arg)
{
	(void)ev;
	(void)is_errno;
	(void)run;
	(void)arg;
	fprintf(stderr, "libdaos_mock: %s: a call with an event in a build without queues\n",
		name);
	abort();
}

#else /* NO_EQ */

#define DER_UNINIT    1015
#define EQ_BASE       0x5000000000ull
#define MAX_EQS       256
#define MAX_EQ_NAMES  16
#define EV_CANARY     0x6d6f636b2d657631ull
#define EV_READY      1
#define EV_RUNNING    2
#define EV_COMPLETED  3
#define EQR_COMPLETED 1u
#define EQR_WAITING   2u

/* When a running event completes (mock_eq_mode). */
#define EQ_PROGRESS 0 /* when a thread makes progress: a poll or a test */
#define EQ_INLINE   1 /* inside the submitting call */
#define EQ_THREAD   2 /* on a thread of the mock, mock_eq_delay ms later */

/* The order in which released operations complete (mock_eq_order). */
#define EQ_FIFO    0
#define EQ_LIFO    1
#define EQ_SHUFFLE 2

#define EVR(ev) ((ev)->ev_private.space)

/* A call made with an event, from its submit until it is reaped. */
struct eq_call {
	struct eq_call *prev, *next;
	daos_event_t   *ev;
	char            name[32];
	int             is_errno;
	int (*run)(void *arg, int go);
	void    *arg;
	uint64_t seq;
	int      released;
	int      fixed; /* complete with fixed_rc without running the call */
	int      fixed_rc;
	uint64_t due; /* thread mode: monotonic nanoseconds */
};

struct eq_list {
	struct eq_call *head, *tail;
	size_t          n;
};

struct eq {
	uint64_t       cookie; /* 0: the slot is free */
	struct eq_list running;
	struct eq_list completed;
	size_t         completing; /* taken off running, the call is running */
	long           inited;     /* events initialised and not finalised */
	int            inside;     /* a thread is inside daos_eq_poll */
	int            waiting;    /* that poll has a timeout above zero */
	pthread_t      poller;
	int            polled;      /* a thread has polled the queue */
	pthread_t      last_poller; /* the thread of the last poll */
};

/* Per call name: the next unlaunched or failed completion, and a count. */
struct eq_named {
	char          name[32];
	int           unlaunched, unlaunched_rc;
	int           fail, fail_rc;
	unsigned long completions;
};

static pthread_cond_t  eq_cv;
static pthread_once_t  eq_once = PTHREAD_ONCE_INIT;
static struct eq       eqs[MAX_EQS];
static uint64_t        eq_next;
static uint64_t        eq_seq;
static int             eq_mode_now = EQ_PROGRESS;
static unsigned        eq_delay_ms;
static int             eq_holding;
static int             eq_order_now = EQ_FIFO;
static uint64_t        eq_rng = 1;
static long            eq_live;
static unsigned long   eq_overlap_count;
static unsigned long   eq_foreign_tests;
static int             eq_park_on; /* polls with a timeout wait inside */
static int             eq_parked;  /* polls that wait inside */
static unsigned long   eq_unreaped_count;
static unsigned long   eq_forced_count;
static int             eq_thread_started;
static struct eq_named eq_names[MAX_EQ_NAMES];
static int             eq_nnames;

static void
eq_init_once(void)
{
	pthread_condattr_t a;

	pthread_condattr_init(&a);
	pthread_condattr_setclock(&a, CLOCK_MONOTONIC);
	pthread_cond_init(&eq_cv, &a);
	pthread_condattr_destroy(&a);
}

static void
eq_take(void)
{
	pthread_once(&eq_once, eq_init_once);
	pthread_mutex_lock(&eq_lock);
}

static uint64_t
mono_ns(void)
{
	struct timespec t;

	clock_gettime(CLOCK_MONOTONIC, &t);
	return (uint64_t)t.tv_sec * 1000000000ull + (uint64_t)t.tv_nsec;
}

/* Wait on eq_cv until `until` (monotonic nanoseconds; 0: no limit). */
static void
eq_wait(uint64_t until)
{
	struct timespec t;

	if (until == 0) {
		pthread_cond_wait(&eq_cv, &eq_lock);
		return;
	}
	t.tv_sec  = (time_t)(until / 1000000000ull);
	t.tv_nsec = (long)(until % 1000000000ull);
	pthread_cond_timedwait(&eq_cv, &eq_lock, &t);
}

static void
eq_broken(const char *call, const char *rule)
{
	fprintf(stderr, "libdaos_mock: %s: %s\n", call, rule);
	abort();
}

static void
l_push(struct eq_list *l, struct eq_call *c)
{
	c->next = NULL;
	c->prev = l->tail;
	if (l->tail)
		l->tail->next = c;
	else
		l->head = c;
	l->tail = c;
	l->n++;
}

static void
l_cut(struct eq_list *l, struct eq_call *c)
{
	if (c->prev)
		c->prev->next = c->next;
	else
		l->head = c->next;
	if (c->next)
		c->next->prev = c->prev;
	else
		l->tail = c->prev;
	c->prev = c->next = NULL;
	l->n--;
}

static struct eq *
eq_find(uint64_t cookie)
{
	if (cookie == 0)
		return NULL;
	for (int i = 0; i < MAX_EQS; i++)
		if (eqs[i].cookie == cookie)
			return &eqs[i];
	return NULL;
}

static struct eq_named *
eq_named(const char *name)
{
	for (int i = 0; i < eq_nnames; i++)
		if (strcmp(eq_names[i].name, name) == 0)
			return &eq_names[i];
	if (eq_nnames == MAX_EQ_NAMES)
		abort();
	snprintf(eq_names[eq_nnames].name, sizeof(eq_names[0].name), "%s", name);
	return &eq_names[eq_nnames++];
}

/* The queue of an event this mock initialised, and its status; aborts on an
 * event it does not know at this address. */
static uint64_t
ev_check(daos_event_t *ev, const char *call, uint64_t *status)
{
	if (EVR(ev)[3] != EV_CANARY)
		eq_broken(call, "an event that is not initialised or was finalised");
	if (EVR(ev)[2] != (uint64_t)(uintptr_t)ev)
		eq_broken(call, "an event at another address than it was initialised at");
	*status = EVR(ev)[0];
	return EVR(ev)[1];
}

/* Who tests an event, before a failure is injected, so a failed test counts
 * as well. The thread that launched the event tests it once, right after the
 * launch; any other test must come from the thread that made the last poll
 * of its queue, or that thread may test an event that the poller finalises
 * at the same time. */
static void
eq_note_tester(daos_event_t *ev)
{
	struct eq *q;
	int        poller, launcher, earlier = 0;

	eq_take();
	if (EVR(ev)[3] != EV_CANARY || EVR(ev)[2] != (uint64_t)(uintptr_t)ev) {
		pthread_mutex_unlock(&eq_lock);
		return; /* the call itself reports it */
	}
	q        = eq_find(EVR(ev)[1]);
	poller   = q && q->polled && pthread_equal(q->last_poller, pthread_self());
	launcher = EVR(ev)[5] == (uint64_t)pthread_self();
	/* The launcher's tests are counted whether or not it also polls. */
	if (launcher)
		earlier = EVR(ev)[6]++ > 0;
	if (!poller && (!launcher || earlier))
		eq_foreign_tests++;
	pthread_mutex_unlock(&eq_lock);
}

/* Run the call of `c`, which is off the running list and counted in
 * q->completing, with eq_lock released; then it is completed. */
static void
eq_run(struct eq *q, struct eq_call *c)
{
	int rc;

	pthread_mutex_unlock(&eq_lock);
	if (c->fixed) {
		c->run(c->arg, 0);
		rc = c->fixed_rc;
	} else {
		rc = c->run(c->arg, 1);
	}
	pthread_mutex_lock(&eq_lock);
	q->completing--;
	/* Written into the caller's event, as the library does. */
	c->ev->ev_error  = rc;
	EVR(c->ev)[0]    = EV_COMPLETED;
	l_push(&q->completed, c);
	eq_named(c->name)->completions++;
	pthread_cond_broadcast(&eq_cv);
}

static int
eq_due(const struct eq_call *c, int thread_side, uint64_t now)
{
	if (!c->released)
		return 0;
	if (eq_mode_now == EQ_THREAD)
		return thread_side && c->due <= now;
	return 1;
}

/* Complete what may complete on `q` now, in the order set. */
static void
eq_progress(struct eq *q, int thread_side)
{
	uint64_t         now = mono_ns();
	size_t           n   = 0, i;
	struct eq_call **pick, *c, *next;

	for (c = q->running.head; c; c = c->next)
		if (eq_due(c, thread_side, now))
			n++;
	if (n == 0)
		return;
	pick = malloc(n * sizeof(*pick));
	if (!pick)
		abort();
	n = 0;
	for (c = q->running.head; c; c = next) {
		next = c->next;
		if (eq_due(c, thread_side, now)) {
			l_cut(&q->running, c);
			pick[n++] = c;
		}
	}
	q->completing += n;
	if (eq_order_now == EQ_LIFO) {
		for (i = 0; i < n / 2; i++) {
			c               = pick[i];
			pick[i]         = pick[n - 1 - i];
			pick[n - 1 - i] = c;
		}
	} else if (eq_order_now == EQ_SHUFFLE) {
		for (i = n; i > 1; i--) {
			eq_rng ^= eq_rng << 13;
			eq_rng ^= eq_rng >> 7;
			eq_rng ^= eq_rng << 17;
			size_t j    = (size_t)(eq_rng % i);
			c           = pick[i - 1];
			pick[i - 1] = pick[j];
			pick[j]     = c;
		}
	}
	for (i = 0; i < n; i++)
		eq_run(q, pick[i]);
	free(pick);
}

/* The thread of thread mode: completes released calls when they are due. */
static void *
eq_thread_main(void *unused)
{
	(void)unused;
	pthread_mutex_lock(&eq_lock);
	for (;;) {
		uint64_t now = mono_ns(), next = 0;
		int      due = 0;

		if (eq_mode_now == EQ_THREAD) {
			for (int i = 0; i < MAX_EQS; i++) {
				if (!eqs[i].cookie)
					continue;
				for (struct eq_call *c = eqs[i].running.head; c; c = c->next) {
					if (!c->released)
						continue;
					if (c->due <= now)
						due = 1;
					else if (next == 0 || c->due < next)
						next = c->due;
				}
			}
		}
		if (due) {
			for (int i = 0; i < MAX_EQS; i++)
				if (eqs[i].cookie)
					eq_progress(&eqs[i], 1);
			continue;
		}
		eq_wait(next);
	}
	return NULL;
}

int
mock_event_submit(const char *name, void *evp, int is_errno, int (*run)(void *arg, int go),
		  void *arg)
{
	daos_event_t    *ev = evp;
	struct eq       *q;
	struct eq_call  *c;
	struct eq_named *nm;
	uint64_t         status, cookie;

	eq_take();
	cookie = ev_check(ev, name, &status);
	if (status != EV_READY) {
		pthread_mutex_unlock(&eq_lock);
		run(arg, 0);
		return -DER_NO_PERM;
	}
	q = eq_find(cookie);
	if (!q) {
		pthread_mutex_unlock(&eq_lock);
		run(arg, 0);
		return -DER_NONEXIST;
	}
	/* The thread that launched the event, and its tests so far. */
	EVR(ev)[5] = (uint64_t)pthread_self();
	EVR(ev)[6] = 0;
	nm         = eq_named(name);
	if (nm->unlaunched) {
		/* Never launched: the error is on the event, nothing is queued. */
		nm->unlaunched = 0;
		ev->ev_error   = nm->unlaunched_rc;
		pthread_mutex_unlock(&eq_lock);
		run(arg, 0);
		return 0;
	}
	c = calloc(1, sizeof(*c));
	if (!c)
		abort();
	c->ev = ev;
	snprintf(c->name, sizeof(c->name), "%s", name);
	c->is_errno = is_errno;
	c->run      = run;
	c->arg      = arg;
	c->seq      = ++eq_seq;
	c->released = !eq_holding;
	c->due      = mono_ns() + (uint64_t)eq_delay_ms * 1000000ull;
	if (nm->fail) {
		nm->fail    = 0;
		c->fixed    = 1;
		c->fixed_rc = nm->fail_rc;
	}
	ev->ev_error = 0;
	EVR(ev)[0]   = EV_RUNNING;
	EVR(ev)[4]   = (uint64_t)(uintptr_t)c;
	if (eq_mode_now == EQ_INLINE && c->released) {
		q->completing++;
		eq_run(q, c);
	} else {
		l_push(&q->running, c);
		if (eq_mode_now == EQ_THREAD && !eq_thread_started) {
			pthread_t t;

			if (pthread_create(&t, NULL, eq_thread_main, NULL) != 0)
				abort();
			pthread_detach(t);
			eq_thread_started = 1;
		}
		pthread_cond_broadcast(&eq_cv);
	}
	pthread_mutex_unlock(&eq_lock);
	return 0;
}

#define EQ_ENTER(name)                                                                             \
	do {                                                                                       \
		int _rc;                                                                           \
		if (mock_enter(name, &_rc))                                                        \
			return _rc;                                                                \
	} while (0)

int
daos_eq_create(daos_handle_t *eqh)
{
	EQ_ENTER("daos_eq_create");
	if (!eqh)
		return -DER_INVAL;
	if (!mock_daos_initialized())
		return -DER_UNINIT;
	eq_take();
	for (int i = 0; i < MAX_EQS; i++) {
		if (eqs[i].cookie || eqs[i].inside)
			continue;
		memset(&eqs[i], 0, sizeof(eqs[i]));
		eqs[i].cookie = EQ_BASE + ++eq_next;
		eqh->cookie   = eqs[i].cookie;
		pthread_mutex_unlock(&eq_lock);
		return 0;
	}
	pthread_mutex_unlock(&eq_lock);
	return -DER_NOMEM;
}

int
daos_eq_destroy(daos_handle_t eqh, int flags)
{
	struct eq *q;

	EQ_ENTER("daos_eq_destroy");
	eq_take();
	if (flags != 0)
		eq_forced_count++;
	q = eq_find(eqh.cookie);
	if (!q) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_NONEXIST;
	}
	if (flags != 0 && (q->running.n || q->completing))
		eq_broken("daos_eq_destroy", "the force flag while events run");
	if (q->running.n || q->completing || q->completed.n) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_BUSY;
	}
	if (q->inited)
		eq_broken("daos_eq_destroy", "an event of the queue is initialised");
	/* The handle is gone at once; a poll still inside returns
	 * -DER_NONEXIST, and only then is the slot free again (as DAOS keeps
	 * the queue until its last reference). */
	q->cookie = 0;
	pthread_cond_broadcast(&eq_cv);
	pthread_mutex_unlock(&eq_lock);
	return 0;
}

int
daos_eq_poll(daos_handle_t eqh, int wait_running, int64_t timeout, unsigned int n,
	     daos_event_t **events)
{
	struct eq *q;
	uint64_t   until = 0;
	int        k     = 0;

	EQ_ENTER("daos_eq_poll");
	if (n == 0 || !events)
		return -DER_INVAL;
	eq_take();
	q = eq_find(eqh.cookie);
	if (!q) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_NONEXIST;
	}
	if (q->inside)
		eq_broken("daos_eq_poll", "a second thread inside the poll of one queue");
	q->inside      = 1;
	q->waiting     = timeout > 0;
	q->poller      = pthread_self();
	q->polled      = 1;
	q->last_poller = q->poller;
	/* Held inside, as a waiting poll, until the hold is lifted or the
	 * queue is destroyed. Counted once on the way in and once on the way
	 * out, so a poll of another queue changes nothing. */
	if (eq_park_on && timeout > 0 && q->cookie == eqh.cookie) {
		eq_parked++;
		while (eq_park_on && q->cookie == eqh.cookie)
			pthread_cond_wait(&eq_cv, &eq_lock);
		eq_parked--;
	}
	if (timeout > 0)
		until = mono_ns() + (uint64_t)timeout * 1000ull;
	for (;;) {
		if (q->cookie != eqh.cookie) {
			/* Destroyed while this poll waited: -DER_NONEXIST, as the
			 * library returns for a queue that is finalising. */
			q->inside  = 0;
			q->waiting = 0;
			pthread_mutex_unlock(&eq_lock);
			return -DER_NONEXIST;
		}
		if (eq_mode_now != EQ_THREAD)
			eq_progress(q, 0);
		if (q->completed.n)
			break;
		if (wait_running && !q->running.n && !q->completing)
			break;
		if (timeout == 0 || (timeout > 0 && mono_ns() >= until))
			break;
		eq_wait(until);
	}
	while ((unsigned int)k < n && q->completed.head) {
		struct eq_call *c = q->completed.head;

		l_cut(&q->completed, c);
		EVR(c->ev)[0] = EV_READY;
		EVR(c->ev)[4] = 0;
		events[k++]   = c->ev;
		free(c);
	}
	q->inside  = 0;
	q->waiting = 0;
	pthread_mutex_unlock(&eq_lock);
	return k;
}

int
daos_eq_query(daos_handle_t eqh, unsigned int query, unsigned int n, daos_event_t **events)
{
	struct eq      *q;
	struct eq_call *c;
	unsigned int    k = 0;
	int             count = 0;

	EQ_ENTER("daos_eq_query");
	eq_take();
	q = eq_find(eqh.cookie);
	if (!q) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_NONEXIST;
	}
	if (query & EQR_COMPLETED) {
		count += (int)q->completed.n;
		for (c = q->completed.head; c && events && k < n; c = c->next)
			events[k++] = c->ev;
	}
	if (query & EQR_WAITING) {
		/* A call that is running at its completion is still waiting. */
		count += (int)(q->running.n + q->completing);
		for (c = q->running.head; c && events && k < n; c = c->next)
			events[k++] = c->ev;
	}
	pthread_mutex_unlock(&eq_lock);
	/* With an array, the number of events written to it, as DAOS does. */
	return events && n > 0 ? (int)k : count;
}

int
daos_event_init(daos_event_t *ev, daos_handle_t eqh, daos_event_t *parent)
{
	struct eq *q;

	EQ_ENTER("daos_event_init");
	if (!ev || parent)
		return -DER_INVAL;
	eq_take();
	if (EVR(ev)[3] == EV_CANARY && EVR(ev)[2] == (uint64_t)(uintptr_t)ev &&
	    (EVR(ev)[0] == EV_RUNNING || EVR(ev)[0] == EV_COMPLETED))
		eq_broken("daos_event_init", "an event that runs or is completed and not reaped");
	q = eq_find(eqh.cookie);
	if (!q) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_NONEXIST;
	}
	memset(ev, 0, sizeof(*ev));
	EVR(ev)[0] = EV_READY;
	EVR(ev)[1] = q->cookie;
	EVR(ev)[2] = (uint64_t)(uintptr_t)ev;
	EVR(ev)[3] = EV_CANARY;
	EVR(ev)[5] = 0;
	EVR(ev)[6] = 0;
	q->inited++;
	eq_live++;
	pthread_mutex_unlock(&eq_lock);
	return 0;
}

int
daos_event_fini(daos_event_t *ev)
{
	struct eq *q;
	uint64_t   status, cookie;

	EQ_ENTER("daos_event_fini");
	eq_take();
	cookie = ev_check(ev, "daos_event_fini", &status);
	q      = eq_find(cookie);
	if (!q) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_NONEXIST;
	}
	if (status == EV_RUNNING) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_BUSY;
	}
	if (status == EV_COMPLETED) {
		/* Completed and not reaped: the library takes it off its list. */
		struct eq_call *c = (struct eq_call *)(uintptr_t)EVR(ev)[4];

		eq_unreaped_count++;
		l_cut(&q->completed, c);
		free(c);
	}
	memset(EVR(ev), 0, 5 * sizeof(uint64_t));
	q->inited--;
	eq_live--;
	pthread_mutex_unlock(&eq_lock);
	return 0;
}

int
daos_event_test(daos_event_t *ev, int64_t timeout, bool *flag)
{
	struct eq *q;
	uint64_t   status, cookie;

	(void)timeout;
	eq_note_tester(ev);
	EQ_ENTER("daos_event_test");
	if (!flag)
		return -DER_INVAL;
	eq_take();
	cookie = ev_check(ev, "daos_event_test", &status);
	q      = eq_find(cookie);
	if (!q) {
		pthread_mutex_unlock(&eq_lock);
		return -DER_NONEXIST;
	}
	if (q->inside && q->waiting && !pthread_equal(q->poller, pthread_self()))
		eq_overlap_count++;
	if (eq_mode_now != EQ_THREAD)
		eq_progress(q, 0);
	status = EVR(ev)[0];
	if (status == EV_COMPLETED) {
		struct eq_call *c = (struct eq_call *)(uintptr_t)EVR(ev)[4];

		l_cut(&q->completed, c);
		free(c);
		EVR(ev)[0] = EV_READY;
		EVR(ev)[4] = 0;
		*flag      = true;
	} else {
		*flag = status == EV_READY;
	}
	pthread_mutex_unlock(&eq_lock);
	return 0;
}

/* Controls of the queue cases. */

void
mock_eq_mode(int mode)
{
	eq_take();
	eq_mode_now = mode;
	pthread_cond_broadcast(&eq_cv);
	pthread_mutex_unlock(&eq_lock);
}

void
mock_eq_delay(unsigned ms)
{
	eq_take();
	eq_delay_ms = ms;
	pthread_mutex_unlock(&eq_lock);
}

/* Keep every later submit running until it is released (on != 0). */
void
mock_eq_hold(int on)
{
	eq_take();
	eq_holding = on != 0;
	pthread_mutex_unlock(&eq_lock);
}

/* Let `n` held calls go, oldest first (0: all); how many. */
unsigned
mock_eq_release(unsigned n)
{
	unsigned done = 0;

	eq_take();
	while (n == 0 || done < n) {
		struct eq_call *oldest = NULL;

		for (int i = 0; i < MAX_EQS; i++) {
			if (!eqs[i].cookie)
				continue;
			for (struct eq_call *c = eqs[i].running.head; c; c = c->next)
				if (!c->released && (!oldest || c->seq < oldest->seq))
					oldest = c;
		}
		if (!oldest)
			break;
		oldest->released = 1;
		done++;
	}
	pthread_cond_broadcast(&eq_cv);
	pthread_mutex_unlock(&eq_lock);
	return done;
}

/* The order of what is let go: 0 as submitted, 1 newest first, 2 shuffled
 * from `seed`. */
void
mock_eq_order(int order, uint64_t seed)
{
	eq_take();
	eq_order_now = order;
	eq_rng       = seed | 1;
	pthread_mutex_unlock(&eq_lock);
}

/* The next call of `name` with an event returns 0, stores `rc` in ev_error,
 * leaves the event ready and queues nothing. */
void
mock_eq_unlaunched(const char *name, int rc)
{
	eq_take();
	struct eq_named *nm = eq_named(name);
	nm->unlaunched      = 1;
	nm->unlaunched_rc   = rc;
	pthread_mutex_unlock(&eq_lock);
}

/* The next call of `name` with an event is accepted and completes with `rc`
 * without running. */
void
mock_eq_fail_completion(const char *name, int rc)
{
	eq_take();
	struct eq_named *nm = eq_named(name);
	nm->fail            = 1;
	nm->fail_rc         = rc;
	pthread_mutex_unlock(&eq_lock);
}

static long
eq_read(const long *v)
{
	long r;

	eq_take();
	r = *v;
	pthread_mutex_unlock(&eq_lock);
	return r;
}

/* Queues that exist. */
long
mock_eq_open(void)
{
	long n = 0;

	eq_take();
	for (int i = 0; i < MAX_EQS; i++)
		if (eqs[i].cookie)
			n++;
	pthread_mutex_unlock(&eq_lock);
	return n;
}

/* The cookie of the i-th queue that exists, 0 when there is none. */
uint64_t
mock_eq_handle(int i)
{
	uint64_t cookie = 0;

	eq_take();
	for (int j = 0; j < MAX_EQS; j++) {
		if (!eqs[j].cookie)
			continue;
		if (i-- == 0) {
			cookie = eqs[j].cookie;
			break;
		}
	}
	pthread_mutex_unlock(&eq_lock);
	return cookie;
}

/* Events initialised and not finalised. */
long
mock_live_events(void)
{
	return eq_read(&eq_live);
}

/* Tests that began while another thread was inside a poll of the same
 * queue with a timeout above zero. */
unsigned long
mock_eq_overlaps(void)
{
	unsigned long n;

	eq_take();
	n = eq_overlap_count;
	pthread_mutex_unlock(&eq_lock);
	return n;
}

/* With `on`, a poll with a timeout above zero stays inside the mock, as a
 * waiting poll, until the hold is lifted; a test of another thread meanwhile
 * meets it for sure. */
void
mock_eq_poll_park(int on)
{
	eq_take();
	eq_park_on = on;
	pthread_cond_broadcast(&eq_cv);
	pthread_mutex_unlock(&eq_lock);
}

/* 1 while at least one poll is held inside by mock_eq_poll_park. */
int
mock_eq_poll_parked(void)
{
	int n;

	eq_take();
	n = eq_parked > 0;
	pthread_mutex_unlock(&eq_lock);
	return n;
}

/* Tests of an event by a thread other than the one that made the last poll
 * of its queue, apart from the one test by the thread that launched it. */
unsigned long
mock_eq_foreign_tests(void)
{
	unsigned long n;

	eq_take();
	n = eq_foreign_tests;
	pthread_mutex_unlock(&eq_lock);
	return n;
}

/* daos_event_fini calls on an event that was completed and not reaped. */
unsigned long
mock_eq_fini_unreaped(void)
{
	unsigned long n;

	eq_take();
	n = eq_unreaped_count;
	pthread_mutex_unlock(&eq_lock);
	return n;
}

/* daos_eq_destroy calls with flags other than 0. */
unsigned long
mock_eq_forced_destroys(void)
{
	unsigned long n;

	eq_take();
	n = eq_forced_count;
	pthread_mutex_unlock(&eq_lock);
	return n;
}

uint64_t
mock_eq_last_sum(void)
{
	uint64_t s;

	eq_take();
	s = eq_sum;
	pthread_mutex_unlock(&eq_lock);
	return s;
}

/* Completions made for calls of `name`. */
unsigned long
mock_eq_completions(const char *name)
{
	unsigned long n;

	eq_take();
	n = eq_named(name)->completions;
	pthread_mutex_unlock(&eq_lock);
	return n;
}

#endif /* NO_EQ */
