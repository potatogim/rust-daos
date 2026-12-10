// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// A test tool, loaded through LD_PRELOAD into one helper process of the
// real-DAOS suite and into nothing else. It stands in front of libcart's
// crt_progress_cond, forwards every call unchanged, and counts the times a
// test of an event (timeout zero) and a waiting poll (timeout above zero)
// of two threads were inside that function on one context at once.
//
// libcart is loaded after this library, as a dependency of a library the
// crate opens with RTLD_LOCAL, so the function to forward to is looked up
// through the handle of the loaded libcart by probe_bind(), which the
// process calls after it loaded the library and before it initialised
// DAOS. A call that arrives before a successful bind binds first and aborts
// when that fails: the probe never makes up a result.

#define _GNU_SOURCE
#include <dlfcn.h>
#include <link.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef int (*cond_cb_t)(void *);
typedef int (*progress_fn)(void *, int64_t, cond_cb_t, void *);
typedef void *(*get_ctx_fn)(void);

int crt_progress_cond(void *crt_ctx, int64_t timeout, cond_cb_t cond_cb, void *arg);

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

/* What probe_bind found. */
static int        bound = -1; /* -1: not tried; 0: bound; else the failed step */
static char       bind_text[2048];
static progress_fn forward;
static get_ctx_fn  global_ctx;
static void       *cart_handle;
static void       *daos_handle;

/* The calls in progress that entered while the window was open. */
#define MAX_CALLS 512
struct call {
	int        used;
	pthread_t  thread;
	void      *ctx;
	cond_cb_t  cb;
	int        waits; /* timeout above zero */
	unsigned   gen;   /* the window the call entered in */
};
static struct call calls[MAX_CALLS];

/* Distinct (context, callback) pairs and contexts seen while open. */
#define MAX_SEEN 64
static struct {
	void     *ctx;
	cond_cb_t cb;
} pairs[MAX_SEEN];
static int      n_pairs;
static void    *contexts[MAX_SEEN];
static int      n_contexts;
static void    *poll_ctx;
static int      poll_ctx_many;
static int      window;
static unsigned gen;
static uint64_t n_calls;
static uint64_t n_met;

struct found {
	const char *prefix;
	int         count;
	char        path[1024];
	uintptr_t   start; /* the lowest address of the object's segments */
};

static const char *base_name(const char *p)
{
	const char *s = strrchr(p, '/');
	return s ? s + 1 : p;
}

static int each_object(struct dl_phdr_info *info, size_t size, void *data)
{
	struct found *f = data;
	(void)size;
	if (info->dlpi_name == NULL || info->dlpi_name[0] == '\0')
		return 0;
	for (int k = 0; k < 2; k++) {
		if (strncmp(base_name(info->dlpi_name), f[k].prefix, strlen(f[k].prefix)) != 0)
			continue;
		f[k].count++;
		snprintf(f[k].path, sizeof(f[k].path), "%s", info->dlpi_name);
		uintptr_t low = UINTPTR_MAX;
		for (int i = 0; i < info->dlpi_phnum; i++)
			if (info->dlpi_phdr[i].p_type == PT_LOAD &&
			    info->dlpi_addr + info->dlpi_phdr[i].p_vaddr < low)
				low = info->dlpi_addr + info->dlpi_phdr[i].p_vaddr;
		f[k].start = low & ~((uintptr_t)sysconf(_SC_PAGESIZE) - 1);
	}
	return 0;
}

/* The object that dladdr names for `addr` starts at `start`. */
static int lies_in(void *addr, uintptr_t start)
{
	Dl_info di;
	if (dladdr(addr, &di) == 0)
		return 0;
	return (uintptr_t)di.dli_fbase == start;
}

static int bind_locked(void)
{
	struct found f[2] = {{"libcart.so", 0, "", 0}, {"libdaos.so", 0, "", 0}};
	void *p;

	dl_iterate_phdr(each_object, f);
	if (f[0].count != 1 || f[1].count != 1) {
		snprintf(bind_text, sizeof(bind_text),
			 "step 1: %d objects named libcart.so*, %d named libdaos.so*", f[0].count,
			 f[1].count);
		return 1;
	}
	cart_handle = dlopen(f[0].path, RTLD_NOLOAD | RTLD_NOW);
	daos_handle = dlopen(f[1].path, RTLD_NOLOAD | RTLD_NOW);
	if (cart_handle == NULL || daos_handle == NULL) {
		snprintf(bind_text, sizeof(bind_text), "step 2: %s", dlerror());
		return 2;
	}
	p = dlsym(cart_handle, "crt_progress_cond");
	if (p == NULL || p == (void *)crt_progress_cond || !lies_in(p, f[0].start)) {
		snprintf(bind_text, sizeof(bind_text),
			 "step 3: crt_progress_cond of %s is %p (the probe's own is %p)", f[0].path,
			 p, (void *)crt_progress_cond);
		return 3;
	}
	forward = (progress_fn)p;
	p = dlsym(RTLD_DEFAULT, "crt_progress_cond");
	if (p != (void *)crt_progress_cond) {
		snprintf(bind_text, sizeof(bind_text),
			 "step 4: the first crt_progress_cond is %p, not the probe's %p", p,
			 (void *)crt_progress_cond);
		return 4;
	}
	p = dlsym(daos_handle, "daos_get_crt_ctx");
	if (p == NULL || !lies_in(p, f[1].start)) {
		snprintf(bind_text, sizeof(bind_text), "step 5: daos_get_crt_ctx of %s is %p",
			 f[1].path, p);
		return 5;
	}
	global_ctx = (get_ctx_fn)p;
	snprintf(bind_text, sizeof(bind_text), "%s at %p, %s at %p", f[0].path,
		 (void *)f[0].start, f[1].path, (void *)f[1].start);
	return 0;
}

int probe_bind(void)
{
	pthread_mutex_lock(&lock);
	if (bound != 0)
		bound = bind_locked();
	int rc = bound;
	pthread_mutex_unlock(&lock);
	return rc;
}

const char *probe_bind_text(void)
{
	return bind_text;
}

/* Opening the window starts every count from zero. */
void probe_window(int open)
{
	pthread_mutex_lock(&lock);
	if (open) {
		memset(calls, 0, sizeof(calls));
		n_pairs = n_contexts = 0;
		poll_ctx = NULL;
		poll_ctx_many = 0;
		n_calls = n_met = 0;
		gen++;
	}
	window = open;
	pthread_mutex_unlock(&lock);
}

uint64_t probe_calls(void)
{
	pthread_mutex_lock(&lock);
	uint64_t v = n_calls;
	pthread_mutex_unlock(&lock);
	return v;
}

uint64_t probe_met(void)
{
	pthread_mutex_lock(&lock);
	uint64_t v = n_met;
	pthread_mutex_unlock(&lock);
	return v;
}

void *probe_poll_context(void)
{
	pthread_mutex_lock(&lock);
	void *v = poll_ctx_many ? NULL : poll_ctx;
	pthread_mutex_unlock(&lock);
	return v;
}

uint64_t probe_callbacks(void)
{
	pthread_mutex_lock(&lock);
	uint64_t v = 0;
	void    *ctx = poll_ctx_many ? NULL : poll_ctx;
	for (int i = 0; ctx != NULL && i < n_pairs; i++)
		if (pairs[i].ctx == ctx)
			v++;
	pthread_mutex_unlock(&lock);
	return v;
}

uint64_t probe_contexts(void)
{
	pthread_mutex_lock(&lock);
	uint64_t v = (uint64_t)n_contexts;
	pthread_mutex_unlock(&lock);
	return v;
}

void *probe_global_context(void)
{
	get_ctx_fn f;
	pthread_mutex_lock(&lock);
	f = bound == 0 ? global_ctx : NULL;
	pthread_mutex_unlock(&lock);
	return f ? f() : NULL;
}

/* Called with the lock held; the slot of the new call, or -1. */
static int enter_locked(void *ctx, int64_t timeout, cond_cb_t cb)
{
	pthread_t self = pthread_self();
	int       waits = timeout > 0;
	int       i, slot = -1, seen;

	n_calls++;
	for (seen = 0, i = 0; i < n_pairs; i++)
		if (pairs[i].ctx == ctx && pairs[i].cb == cb)
			seen = 1;
	if (!seen && n_pairs < MAX_SEEN) {
		pairs[n_pairs].ctx = ctx;
		pairs[n_pairs].cb = cb;
		n_pairs++;
	}
	for (seen = 0, i = 0; i < n_contexts; i++)
		if (contexts[i] == ctx)
			seen = 1;
	if (!seen && n_contexts < MAX_SEEN)
		contexts[n_contexts++] = ctx;
	if (waits) {
		if (poll_ctx == NULL)
			poll_ctx = ctx;
		else if (poll_ctx != ctx)
			poll_ctx_many = 1;
	}
	for (i = 0; i < MAX_CALLS; i++) {
		struct call *c = &calls[i];
		if (!c->used || pthread_equal(c->thread, self) || c->ctx != ctx || c->cb == cb)
			continue;
		if (c->waits != waits) {
			n_met++;
			break;
		}
	}
	for (i = 0; i < MAX_CALLS; i++)
		if (!calls[i].used) {
			calls[i].used = 1;
			calls[i].thread = self;
			calls[i].ctx = ctx;
			calls[i].cb = cb;
			calls[i].waits = waits;
			calls[i].gen = gen;
			slot = i;
			break;
		}
	return slot;
}

int crt_progress_cond(void *crt_ctx, int64_t timeout, cond_cb_t cond_cb, void *arg)
{
	int      slot = -1, rc;
	unsigned g = 0;

	pthread_mutex_lock(&lock);
	if (bound != 0)
		bound = bind_locked();
	if (bound != 0) {
		fprintf(stderr, "progress probe: not bound, nothing to forward to: %s\n",
			bind_text);
		abort();
	}
	if (window)
		slot = enter_locked(crt_ctx, timeout, cond_cb);
	g = gen;
	pthread_mutex_unlock(&lock);

	rc = forward(crt_ctx, timeout, cond_cb, arg);

	if (slot >= 0) {
		pthread_mutex_lock(&lock);
		if (calls[slot].gen == g)
			calls[slot].used = 0;
		pthread_mutex_unlock(&lock);
	}
	return rc;
}
