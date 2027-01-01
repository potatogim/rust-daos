// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
// Portions transcribed from DAOS headers, BSD-2-Clause-Patent, see LICENSE-THIRD-PARTY
//
// Stand-in for libdfs.so, used by tests/dlopen_mock.rs. Linked against
// libdaos_mock.so.2 (rpath $ORIGIN) like the real libdfs is linked against
// libdaos, so the crate's lookup of daos_* through the libdfs handle is
// exercised. Implements the dfs_* calls of the crate over an in-memory table.
// dfs_mount takes pool and container handles from libdaos_mock and holds the
// container (its daos_cont_close returns -DER_BUSY until dfs_umount); it
// fails with EINVAL on a container that is not a POSIX container.
//
// Build variants: -DOMIT_DFS_STAT leaves out a required symbol;
// -DOMIT_DFS_QUERY, -DOMIT_DFS_READDIRPLUS and -DOMIT_DFS_MOVE leave out
// optional ones; -DWITH_CONNECT_SNAP adds dfs_connect_snap, the function by
// which the crate recognises DAOS 2.8.
//
// A POSIX container keeps the dfs_attr_t it was created with (in
// libdaos_mock). dfs_mount refuses a container created with DFS_BALANCED
// unless the flags carry that bit, as libdfs does.
//
// Load pause: when RUST_DAOS_MOCK_LOAD_PAUSE names a directory, the library
// constructor creates "entered" in it and waits (up to 10 s) until "release"
// exists, so a test can fork while another thread is inside dlopen. Without
// the variable the constructor does nothing.
//
// dfs_read and dfs_write with an event are checked when they are made and
// handed to mock_event_submit of libdaos_mock; their I/O runs when the event
// completes.
//
// Calls and error paths only; layouts are checked by the ABI probe.

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* Declarations as in gurt/types.h, daos_types.h and daos_fs.h. */
typedef struct {
	void  *iov_buf;
	size_t iov_buf_len;
	size_t iov_len;
} d_iov_t;
typedef struct {
	uint32_t sg_nr;
	uint32_t sg_nr_out;
	d_iov_t *sg_iovs;
} d_sg_list_t;
#define DAOS_ANCHOR_BUF_MAX 104
typedef struct {
	uint16_t da_type;
	uint16_t da_shard;
	uint32_t da_flags;
	uint64_t da_sub_anchors;
	uint8_t  da_buf[DAOS_ANCHOR_BUF_MAX];
} daos_anchor_t;
#define DAOS_ANCHOR_TYPE_EOF 3
typedef struct {
	uint64_t cookie;
} daos_handle_t;
typedef struct dfs     dfs_t;
typedef struct dfs_obj dfs_obj_t;
typedef int (*dfs_filler_cb_t)(dfs_t *dfs, dfs_obj_t *obj, const char name[], void *arg);

__attribute__((constructor)) static void
mock_load_pause(void)
{
	const char *dir = getenv("RUST_DAOS_MOCK_LOAD_PAUSE");
	char        path[4096];
	int         fd;

	if (dir == NULL || dir[0] == 0)
		return;
	snprintf(path, sizeof(path), "%s/entered", dir);
	fd = open(path, O_CREAT | O_WRONLY, 0600);
	if (fd >= 0)
		close(fd);
	snprintf(path, sizeof(path), "%s/release", dir);
	for (int i = 0; i < 1000 && access(path, F_OK) != 0; i++)
		usleep(10000);
}

/* From libdaos_mock.so.2. */
int mock_enter(const char *name, int *rc);
int mock_partial_take(const char *name, uint64_t *bytes, int *rc);
int mock_thread_event_check(void);
int mock_event_submit(const char *name, void *ev, int is_errno, int (*run)(void *arg, int go),
		      void *arg);
void mock_eq_note_sum(uint64_t sum);
int mock_daos_initialized(void);
int mock_cont_mount(daos_handle_t poh, daos_handle_t coh, int flags, void *attr, size_t len,
		    int (*refused)(const void *attr, int flags, int rw));
void mock_cont_umount(daos_handle_t coh);
int mock_cont_create(daos_handle_t poh, const char *label, void *prop, unsigned char *uuid,
		     int posix);
int mock_cont_dfs_attr_store(const unsigned char *uuid, const void *attr, size_t len);
int mock_class_is_ec(unsigned ord);
int mock_list_begin(void *anchor, int attaches, int dir);
int mock_key_order(const void *a, size_t alen, const void *b, size_t blen);
int mock_list_page(void *anchor, const void *const *keys, const size_t *lens, size_t total,
		   size_t max, size_t cap, size_t *first, size_t *n, uint64_t *need);
long mock_attached(int dir);

#define DFS_BALANCED 4

/* Classes and chunk size of entries made without them: S1, S16, 1 MiB. */
#define MOCK_DIR_CLASS  ((1u << 24) | 1)
#define MOCK_FILE_CLASS ((1u << 24) | 16)
#define MOCK_CHUNK      (1u << 20)
/* Upper half of the object id this mock reports for an entry. */
#define MOCK_OID_HI(e)  (((uint64_t)(S_ISDIR((e)->mode) ? 0 : 13) << 56) | ((uint64_t)((e)->cid >> 24) << 48) | ((uint64_t)((e)->cid & 0xffff) << 32) | 0x5eed)

/* dfs_attr_t (daos_fs.h); da_props points to a daos_prop_t. */
typedef struct {
	uint64_t da_id;
	uint64_t da_chunk_size;
	uint32_t da_oclass_id;
	void    *da_props;
	uint32_t da_mode;
	uint32_t da_dir_oclass_id;
	uint32_t da_file_oclass_id;
	char     da_hints[128];
} dfs_attr_t;

/* Map the DER codes mock_cont_create returns to errno, as libdfs does. */
static int
der2errno(int rc)
{
	switch (rc) {
	case 0:
		return 0;
	case -1001:
		return EPERM;
	case -1002:
	case -1003:
		return EINVAL;
	case -1004:
		return EEXIST;
	case -1005:
		return ENOENT;
	default:
		return EIO;
	}
}

struct dfs {
	int           ro;
	daos_handle_t coh;
	dfs_attr_t    attr; /* of the container */
};
struct dfs_obj {
	char     path[4096];
	uint64_t oid;
	uint64_t oid_hi;
	mode_t   mode;
	int      flags;
};
struct entry {
	char    *path;
	uint64_t oid;
	mode_t   mode;
	gid_t    gid;
	char    *data;
	size_t   size;
	uint32_t cid;       /* object class the entry was made with */
	uint64_t chunk;     /* chunk size of a file */
	uint32_t def_cid;   /* directory: class recorded for new entries */
	uint64_t def_chunk; /* directory: chunk size recorded for new files */
};

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static struct entry   *ents;
static size_t          nents, cap;
static uint64_t        next_oid = 2;
static int             dfs_count;
static long            live_objects;

/* Objects returned by dfs_lookup/dfs_open and not yet released. */
long
mock_live_objects(void)
{
	long n;

	pthread_mutex_lock(&lock);
	n = live_objects;
	pthread_mutex_unlock(&lock);
	return n;
}

#define ENTER(name)                                                                                \
	do {                                                                                       \
		int _rc;                                                                           \
		if (mock_enter(name, &_rc))                                                        \
			return _rc;                                                                \
	} while (0)
#define EVENT()                                                                                    \
	do {                                                                                       \
		int _rc = mock_thread_event_check();                                               \
		if (_rc)                                                                           \
			return _rc;                                                                \
	} while (0)

static struct entry *
find(const char *path)
{
	for (size_t i = 0; i < nents; i++)
		if (strcmp(ents[i].path, path) == 0)
			return &ents[i];
	return NULL;
}

static struct entry *
add(const char *path, mode_t mode)
{
	if (nents == cap) {
		cap  = cap ? cap * 2 : 64;
		ents = realloc(ents, cap * sizeof(*ents));
	}
	struct entry *e = &ents[nents++];
	memset(e, 0, sizeof(*e));
	e->path = strdup(path);
	e->oid  = next_oid++;
	e->mode = mode;
	e->gid  = getegid();
	return e;
}

static void
del(struct entry *e)
{
	free(e->path);
	free(e->data);
	*e = ents[--nents];
}

static void
ensure_root(void)
{
	if (!find("/"))
		add("/", S_IFDIR | 0755);
}

static int
child(char *out, const char *dir, const char *name)
{
	size_t len;

	if (name == NULL || (len = strlen(name)) == 0 || len > 255 || strchr(name, '/'))
		return EINVAL;
	if (strcmp(dir, "/") == 0)
		snprintf(out, 4096, "/%s", name);
	else
		snprintf(out, 4096, "%s/%s", dir, name);
	return 0;
}

static int
parent_path(dfs_obj_t *parent, const char **dir)
{
	if (parent == NULL) {
		*dir = "/";
		return 0;
	}
	if (!S_ISDIR(parent->mode))
		return ENOTDIR;
	struct entry *e = find(parent->path);
	if (!e || e->oid != parent->oid)
		return ENOENT;
	*dir = parent->path;
	return 0;
}

static int
is_below(const char *path, const char *dir)
{
	size_t n = strlen(dir);

	if (strcmp(dir, "/") == 0)
		return strcmp(path, "/") != 0;
	return strncmp(path, dir, n) == 0 && path[n] == '/';
}

static int
is_child(const char *path, const char *dir)
{
	if (!is_below(path, dir))
		return 0;
	const char *rest = path + (strcmp(dir, "/") == 0 ? 1 : strlen(dir) + 1);
	return strchr(rest, '/') == NULL;
}

static void
fill(struct entry *e, struct stat *st)
{
	memset(st, 0, sizeof(*st));
	st->st_mode = e->mode;
	st->st_size = (off_t)e->size;
	st->st_uid  = geteuid();
	st->st_gid  = e->gid;
	/* A time of its own for each object. */
	st->st_mtim.tv_sec  = 1000000000 + (time_t)e->oid;
	st->st_mtim.tv_nsec = 123456789;
}

int
dfs_init(void)
{
	ENTER("dfs_init");
	if (!mock_daos_initialized())
		return EIO;
	pthread_mutex_lock(&lock);
	dfs_count++;
	ensure_root();
	pthread_mutex_unlock(&lock);
	return 0;
}

int
dfs_fini(void)
{
	ENTER("dfs_fini");
	pthread_mutex_lock(&lock);
	dfs_count--;
	pthread_mutex_unlock(&lock);
	return 0;
}

/*
 * A da_mode that the next POSIX container creation keeps in place of the
 * one it is given, for mock_set_next_create_mode; -1 when none is set.
 */
static long long next_create_mode = -1;

void
mock_set_next_create_mode(uint32_t mode)
{
	pthread_mutex_lock(&lock);
	next_create_mode = mode;
	pthread_mutex_unlock(&lock);
}

/* Create a POSIX container and keep its attributes. */
static int
cont_create(daos_handle_t poh, const char *label, dfs_attr_t *attr, unsigned char *uuid)
{
	unsigned char made[16];
	dfs_attr_t    kept;
	int           rc;

	if (attr && (attr->da_mode & ~(uint32_t)DFS_BALANCED))
		return EINVAL;
	rc = der2errno(mock_cont_create(poh, label, attr ? attr->da_props : NULL, made, 1));
	if (rc)
		return rc;
	memset(&kept, 0, sizeof(kept));
	if (attr)
		kept = *attr;
	kept.da_props = NULL;
	pthread_mutex_lock(&lock);
	if (next_create_mode >= 0)
		kept.da_mode = (uint32_t)next_create_mode;
	next_create_mode = -1;
	pthread_mutex_unlock(&lock);
	rc = mock_cont_dfs_attr_store(made, &kept, sizeof(kept));
	if (uuid)
		memcpy(uuid, made, 16);
	return rc;
}

/* The flags of the last dfs_mount that succeeded, for mock_last_mount_flags. */
static int last_mount_flags;

int
mock_last_mount_flags(void)
{
	int flags;

	pthread_mutex_lock(&lock);
	flags = last_mount_flags;
	pthread_mutex_unlock(&lock);
	return flags;
}

/* Whether a container with these attributes is not mounted with `flags`. */
static int
mount_refused(const void *attr, int flags, int rw)
{
	if ((flags & O_ACCMODE) == O_RDWR && !rw)
		return EPERM;
	if ((((const dfs_attr_t *)attr)->da_mode & DFS_BALANCED) && !(flags & DFS_BALANCED))
		return EPERM;
	return 0;
}

int
dfs_mount(daos_handle_t poh, daos_handle_t coh, int flags, dfs_t **dfs)
{
	int        rc;
	dfs_attr_t attr;

	ENTER("dfs_mount");
	EVENT();
	if (dfs_count == 0)
		return EACCES;
	if (!dfs)
		return EINVAL;
	rc = mock_cont_mount(poh, coh, flags, &attr, sizeof(attr), mount_refused);
	if (rc)
		return rc;
	*dfs         = calloc(1, sizeof(**dfs));
	(*dfs)->ro   = (flags & O_ACCMODE) == O_RDONLY;
	(*dfs)->coh  = coh;
	(*dfs)->attr = attr;
	pthread_mutex_lock(&lock);
	last_mount_flags = flags;
	pthread_mutex_unlock(&lock);
	return 0;
}

int
dfs_cont_create(daos_handle_t poh, unsigned char *uuid, dfs_attr_t *attr, daos_handle_t *coh,
		dfs_t **dfs)
{
	ENTER("dfs_cont_create");
	EVENT();
	if (!uuid || coh || dfs)
		return EINVAL;
	return cont_create(poh, NULL, attr, uuid);
}

int
dfs_cont_create_with_label(daos_handle_t poh, const char *label, dfs_attr_t *attr,
			   unsigned char *uuid, daos_handle_t *coh, dfs_t **dfs)
{
	ENTER("dfs_cont_create_with_label");
	EVENT();
	if (!label || coh || dfs)
		return EINVAL;
	return cont_create(poh, label, attr, uuid);
}

int
dfs_umount(dfs_t *dfs)
{
	ENTER("dfs_umount");
	EVENT();
	if (!dfs)
		return EINVAL;
	mock_cont_umount(dfs->coh);
	free(dfs);
	return 0;
}

int
dfs_lookup(dfs_t *dfs, const char *path, int flags, dfs_obj_t **obj, mode_t *mode, struct stat *stbuf)
{
	ENTER("dfs_lookup");
	EVENT();
	if (!dfs || !path || !obj || path[0] != '/')
		return EINVAL;
	if (dfs->ro && (flags & O_ACCMODE) != O_RDONLY)
		return EPERM;
	char norm[4096];
	snprintf(norm, sizeof(norm), "%s", path);
	size_t n = strlen(norm);
	while (n > 1 && norm[n - 1] == '/')
		norm[--n] = 0;
	pthread_mutex_lock(&lock);
	struct entry *e = find(norm);
	if (!e) {
		pthread_mutex_unlock(&lock);
		return ENOENT;
	}
	dfs_obj_t *o = calloc(1, sizeof(*o));
	live_objects++;
	snprintf(o->path, sizeof(o->path), "%s", norm);
	o->oid    = e->oid;
	o->oid_hi = MOCK_OID_HI(e);
	o->mode   = e->mode;
	o->flags  = flags;
	if (mode)
		*mode = e->mode;
	if (stbuf)
		fill(e, stbuf);
	pthread_mutex_unlock(&lock);
	*obj = o;
	return 0;
}

int
dfs_open(dfs_t *dfs, dfs_obj_t *parent, const char *name, mode_t mode, int flags, uint32_t cid,
	 uint64_t chunk_size, const char *value, dfs_obj_t **obj)
{
	const char *dir;
	char        path[4096];
	int         rc;

	(void)value;
	ENTER("dfs_open");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (flags & O_APPEND)
		return ENOTSUP;
	if (dfs->ro && (flags & O_CREAT))
		return EPERM;
	if (!obj || !S_ISREG(mode))
		return EINVAL;
	pthread_mutex_lock(&lock);
	rc = parent_path(parent, &dir);
	if (rc == 0)
		rc = child(path, dir, name);
	struct entry *e = rc ? NULL : find(path);
	if (rc == 0 && e) {
		if ((flags & O_CREAT) && (flags & O_EXCL))
			rc = EEXIST;
		else if (!S_ISREG(e->mode))
			rc = EINVAL;
		else if ((flags & O_TRUNC) && dfs->ro)
			rc = EPERM;
		else if (flags & O_TRUNC)
			e->size = 0;
	} else if (rc == 0) {
		if (flags & O_CREAT) {
			e        = add(path, mode);
			e->cid   = cid ? cid : MOCK_FILE_CLASS;
			e->chunk = chunk_size ? chunk_size : MOCK_CHUNK;
		} else {
			rc = ENOENT;
		}
	}
	if (rc == 0) {
		dfs_obj_t *o = calloc(1, sizeof(*o));
		live_objects++;
		snprintf(o->path, sizeof(o->path), "%s", path);
		o->oid    = e->oid;
		o->oid_hi = MOCK_OID_HI(e);
		o->mode   = mode;
		o->flags  = flags;
		*obj      = o;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

int
dfs_release(dfs_obj_t *obj)
{
	ENTER("dfs_release");
	EVENT();
	if (!obj)
		return EINVAL;
	pthread_mutex_lock(&lock);
	live_objects--;
	pthread_mutex_unlock(&lock);
	free(obj);
	return 0;
}

static struct entry *
obj_entry(dfs_obj_t *obj, int *rc)
{
	if (!obj) {
		*rc = EINVAL;
		return NULL;
	}
	struct entry *e = find(obj->path);
	if (!e || e->oid != obj->oid) {
		*rc = ENOENT;
		return NULL;
	}
	*rc = 0;
	return e;
}

/* The I/O of a read, following the pointers it was given. */
static int
read_body(dfs_obj_t *obj, d_sg_list_t *sgl, uint64_t off, uint64_t *read_size, int partial,
	  uint64_t limit, int prc)
{
	int rc;

	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (e) {
		size_t want = sgl->sg_iovs[0].iov_len;
		if (partial && want > limit)
			want = limit;
		size_t n = off >= e->size ? 0 : e->size - off;
		if (n > want)
			n = want;
		/* At or past the end there is nothing to copy, and an empty
		 * entry has no data at all. */
		if (n > 0)
			memcpy(sgl->sg_iovs[0].iov_buf, e->data + off, n);
		if (partial)
			rc = prc;
		else
			*read_size = n;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/* The I/O of a write; *sum gets the byte sum of what it read. */
static int
write_body(dfs_obj_t *obj, d_sg_list_t *sgl, uint64_t off, int partial, uint64_t limit, int prc,
	   uint64_t *sum)
{
	int rc;

	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (e) {
		size_t len = sgl->sg_iovs[0].iov_len;
		if (partial && len > limit)
			len = limit;
		if (partial)
			rc = prc;
		/* Nothing to store: as in libdfs the file is not changed. */
		if (len > 0 && off + len > e->size) {
			e->data = realloc(e->data, off + len);
			memset(e->data + e->size, 0, off + len - e->size);
			e->size = off + len;
		}
		if (len > 0)
			memcpy(e->data + off, sgl->sg_iovs[0].iov_buf, len);
		if (sum) {
			const unsigned char *b = sgl->sg_iovs[0].iov_buf;
			*sum                   = 0;
			for (size_t i = 0; i < len; i++)
				*sum += b[i];
		}
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/* A read or write made with an event: what its completion needs. The
 * pointers are followed when it completes, not copied now. */
struct io_req {
	int          write;
	dfs_obj_t   *obj;
	d_sg_list_t *sgl;
	uint64_t     off;
	uint64_t    *read_size;
	int          partial;
	uint64_t     limit;
	int          prc;
};

static int
io_run(void *arg, int go)
{
	struct io_req *r  = arg;
	int            rc = 0;

	if (go) {
		if (r->write) {
			uint64_t sum = 0;

			rc = write_body(r->obj, r->sgl, r->off, r->partial, r->limit, r->prc, &sum);
			mock_eq_note_sum(sum);
		} else {
			rc = read_body(r->obj, r->sgl, r->off, r->read_size, r->partial, r->limit,
				       r->prc);
		}
	}
	free(r);
	return rc;
}

static int
io_submit(int write, dfs_obj_t *obj, d_sg_list_t *sgl, uint64_t off, uint64_t *read_size, void *ev)
{
	struct io_req *r = calloc(1, sizeof(*r));
	int            rc;

	if (!r)
		return ENOMEM;
	r->write     = write;
	r->obj       = obj;
	r->sgl       = sgl;
	r->off       = off;
	r->read_size = read_size;
	r->partial   = mock_partial_take(write ? "dfs_write" : "dfs_read", &r->limit, &r->prc);
	rc = mock_event_submit(write ? "dfs_write" : "dfs_read", ev, 1, io_run, r);
	return rc < 0 ? EIO : rc;
}

int
dfs_read(dfs_t *dfs, dfs_obj_t *obj, d_sg_list_t *sgl, uint64_t off, uint64_t *read_size, void *ev)
{
	ENTER("dfs_read");
	EVENT();
	if (!dfs || !obj || !S_ISREG(obj->mode) || !sgl || !read_size)
		return EINVAL;
	if ((obj->flags & O_ACCMODE) == O_WRONLY)
		return EPERM;
	if (sgl->sg_nr != 1 || !sgl->sg_iovs || sgl->sg_iovs[0].iov_len > sgl->sg_iovs[0].iov_buf_len)
		return EINVAL;
	if (ev)
		return io_submit(0, obj, sgl, off, read_size, ev);
	/* A partial failure: only the leading bytes of the request are handled,
	 * and the count is not reported. */
	uint64_t limit   = 0;
	int      prc     = 0;
	int      partial = mock_partial_take("dfs_read", &limit, &prc);
	return read_body(obj, sgl, off, read_size, partial, limit, prc);
}

int
dfs_write(dfs_t *dfs, dfs_obj_t *obj, d_sg_list_t *sgl, uint64_t off, void *ev)
{
	ENTER("dfs_write");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (dfs->ro)
		return EPERM;
	if (!obj || !S_ISREG(obj->mode) || !sgl)
		return EINVAL;
	if ((obj->flags & O_ACCMODE) == O_RDONLY)
		return EPERM;
	if (sgl->sg_nr != 1 || !sgl->sg_iovs || sgl->sg_iovs[0].iov_len > sgl->sg_iovs[0].iov_buf_len)
		return EINVAL;
	if (ev) {
		int rc = io_submit(1, obj, sgl, off, NULL, ev);

		/* libdfs reads the mount once more after the submit: a mount
		 * freed before this call returned is read after its free. */
		(void)*(volatile int *)&dfs->ro;
		return rc;
	}
	/* A partial failure: only the leading bytes of the request are stored. */
	uint64_t limit   = 0;
	int      prc     = 0;
	int      partial = mock_partial_take("dfs_write", &limit, &prc);
	return write_body(obj, sgl, off, partial, limit, prc, NULL);
}

int
dfs_get_size(dfs_t *dfs, dfs_obj_t *obj, uint64_t *size)
{
	int rc;

	ENTER("dfs_get_size");
	EVENT();
	if (!dfs || !size)
		return EINVAL;
	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (e)
		*size = e->size;
	pthread_mutex_unlock(&lock);
	return rc;
}

static int
cmp_str(const void *a, const void *b)
{
	const char *x = *(char *const *)a, *y = *(char *const *)b;

	return mock_key_order(x, strlen(x), y, strlen(y));
}

/* Give the directory `path` the object class `cid`, as if it had been made
 * with it. */
void
mock_set_dir_class(const char *path, uint32_t cid)
{
	pthread_mutex_lock(&lock);
	struct entry *e = find(path);
	if (!e || !S_ISDIR(e->mode))
		abort();
	e->cid = cid;
	pthread_mutex_unlock(&lock);
}

/* Unfinished directory listings with memory attached to their anchor. */
long
mock_dfs_attached_listings(void)
{
	return mock_attached(1);
}

/*
 * As libdfs: list calls until the count or the bytes are used up, each with
 * what is left of both, and the filler (which may be NULL) for every name. A
 * first name that does not fit into the bytes that are left fails the call.
 */
int
dfs_iterate(dfs_t *dfs, dfs_obj_t *obj, daos_anchor_t *anchor, uint32_t *nr, size_t size,
	    dfs_filler_cb_t op, void *arg)
{
	int rc;

	ENTER("dfs_iterate");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (!obj || !S_ISDIR(obj->mode))
		return ENOTDIR;
	if (size == 0 || *nr == 0)
		return 0;
	if (!anchor)
		return EINVAL;
	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (!e) {
		pthread_mutex_unlock(&lock);
		return rc;
	}
	int    ec    = mock_class_is_ec(e->cid >> 24);
	char **names = calloc(nents + 1, sizeof(char *));
	size_t count = 0;
	size_t skip  = strcmp(obj->path, "/") == 0 ? 1 : strlen(obj->path) + 1;
	for (size_t i = 0; i < nents; i++)
		if (is_child(ents[i].path, obj->path))
			names[count++] = strdup(ents[i].path + skip);
	pthread_mutex_unlock(&lock);
	qsort(names, count, sizeof(char *), cmp_str);

	size_t  *lens = calloc(count + 1, sizeof(*lens));
	uint32_t got  = 0;
	for (size_t i = 0; i < count; i++)
		lens[i] = strlen(names[i]);
	rc = 0;
	while (rc == 0 && anchor->da_type != DAOS_ANCHOR_TYPE_EOF && got < *nr && size > 0) {
		size_t   first, n;
		uint64_t need;

		rc = mock_list_begin(anchor, ec, 1);
		if (rc)
			break;
		if (mock_list_page(anchor, (const void *const *)names, lens, count, *nr - got, size,
				   &first, &n, &need)) {
			rc = E2BIG;
			break;
		}
		for (size_t i = first; i < first + n && rc == 0; i++) {
			char buf[256];
			snprintf(buf, sizeof(buf), "%s", names[i]);
			if (op)
				rc = op(dfs, obj, buf, arg);
			size -= lens[i];
			got++;
		}
	}
	if (rc == 0)
		*nr = got;
	free(lens);
	for (size_t i = 0; i < count; i++)
		free(names[i]);
	free(names);
	return rc;
}

int
dfs_mkdir(dfs_t *dfs, dfs_obj_t *parent, const char *name, mode_t mode, uint32_t cid)
{
	const char *dir;
	char        path[4096];
	int         rc;

	ENTER("dfs_mkdir");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (dfs->ro)
		return EPERM;
	pthread_mutex_lock(&lock);
	rc = parent_path(parent, &dir);
	if (rc == 0)
		rc = child(path, dir, name);
	if (rc == 0 && find(path))
		rc = EEXIST;
	if (rc == 0)
		add(path, S_IFDIR | mode)->cid = cid ? cid : MOCK_DIR_CLASS;
	pthread_mutex_unlock(&lock);
	return rc;
}

int
dfs_remove(dfs_t *dfs, dfs_obj_t *parent, const char *name, bool force, void *oid)
{
	const char *dir;
	char        path[4096];
	int         rc;

	(void)oid;
	ENTER("dfs_remove");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (dfs->ro)
		return EPERM;
	pthread_mutex_lock(&lock);
	rc = parent_path(parent, &dir);
	if (rc == 0)
		rc = child(path, dir, name);
	struct entry *e = rc ? NULL : find(path);
	if (rc == 0 && !e)
		rc = ENOENT;
	if (rc == 0 && S_ISDIR(e->mode)) {
		int has = 0;
		for (size_t i = 0; i < nents; i++)
			if (is_below(ents[i].path, path))
				has = 1;
		if (has && !force) {
			rc = ENOTEMPTY;
		} else {
			for (size_t i = 0; i < nents;)
				if (is_below(ents[i].path, path))
					del(&ents[i]);
				else
					i++;
		}
	}
	if (rc == 0)
		del(find(path));
	pthread_mutex_unlock(&lock);
	return rc;
}

#ifndef OMIT_DFS_STAT
int
dfs_stat(dfs_t *dfs, dfs_obj_t *parent, const char *name, struct stat *stbuf)
{
	const char *dir;
	char        path[4096];
	int         rc = 0;

	ENTER("dfs_stat");
	EVENT();
	if (!dfs || !stbuf)
		return EINVAL;
	pthread_mutex_lock(&lock);
	if (parent == NULL && name == NULL) {
		snprintf(path, sizeof(path), "/");
	} else {
		rc = parent_path(parent, &dir);
		if (rc == 0)
			rc = child(path, dir, name);
	}
	struct entry *e = rc ? NULL : find(path);
	if (rc == 0 && !e)
		rc = ENOENT;
	if (rc == 0)
		fill(e, stbuf);
	pthread_mutex_unlock(&lock);
	return rc;
}
#endif

int
dfs_ostat(dfs_t *dfs, dfs_obj_t *obj, struct stat *stbuf)
{
	int rc;

	ENTER("dfs_ostat");
	EVENT();
	if (!dfs || !stbuf)
		return EINVAL;
	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (e)
		fill(e, stbuf);
	pthread_mutex_unlock(&lock);
	return rc;
}

int
dfs_lookup_rel(dfs_t *dfs, dfs_obj_t *parent, const char *name, int flags, dfs_obj_t **obj,
	       mode_t *mode, struct stat *stbuf)
{
	const char *dir;
	char        path[4096];
	int         rc;

	ENTER("dfs_lookup_rel");
	EVENT();
	if (!dfs || !obj)
		return EINVAL;
	if (dfs->ro && (flags & O_ACCMODE) != O_RDONLY)
		return EPERM;
	pthread_mutex_lock(&lock);
	rc = parent_path(parent, &dir);
	if (rc == 0)
		rc = child(path, dir, name);
	struct entry *e = rc ? NULL : find(path);
	if (rc == 0 && !e)
		rc = ENOENT;
	if (rc == 0) {
		dfs_obj_t *o = calloc(1, sizeof(*o));
		live_objects++;
		snprintf(o->path, sizeof(o->path), "%s", path);
		o->oid    = e->oid;
		o->oid_hi = MOCK_OID_HI(e);
		o->mode   = e->mode;
		o->flags  = flags;
		if (mode)
			*mode = e->mode;
		if (stbuf)
			fill(e, stbuf);
		*obj = o;
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

typedef struct {
	uint64_t lo;
	uint64_t hi;
} daos_obj_id_t;

/* The id the handle holds, whatever its name leads to by now. */
int
dfs_obj2id(dfs_obj_t *obj, daos_obj_id_t *oid)
{
	ENTER("dfs_obj2id");
	if (!obj || !oid)
		return EINVAL;
	oid->lo = obj->oid;
	oid->hi = obj->oid_hi;
	return 0;
}

/* dfs_obj_info_t (daos_fs.h). */
typedef struct {
	uint32_t      doi_oclass_id;
	uint64_t      doi_chunk_size;
	uint32_t      doi_dir_oclass_id;
	uint32_t      doi_file_oclass_id;
	daos_obj_id_t doi_oid;
} dfs_obj_info_t;

/* When set, dfs_obj_get_info leaves doi_oid alone, as DAOS before 2.6.4. */
static int info_without_id;

void
mock_obj_info_without_id(int on)
{
	pthread_mutex_lock(&lock);
	info_without_id = on;
	pthread_mutex_unlock(&lock);
}

/*
 * As libdfs: the two default classes are written for a directory only, and
 * nothing else of the structure is touched for a file.
 */
int
dfs_obj_get_info(dfs_t *dfs, dfs_obj_t *obj, dfs_obj_info_t *info)
{
	int rc;

	(void)dfs;
	ENTER("dfs_obj_get_info");
	if (!obj || !info)
		return EINVAL;
	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (e) {
		if (!info_without_id) {
			info->doi_oid.lo = e->oid;
			info->doi_oid.hi = MOCK_OID_HI(e);
		}
		info->doi_oclass_id = e->cid;
		if (S_ISDIR(e->mode)) {
			info->doi_dir_oclass_id  = e->def_cid ? e->def_cid : MOCK_DIR_CLASS;
			info->doi_file_oclass_id = e->def_cid ? e->def_cid : MOCK_FILE_CLASS;
			info->doi_chunk_size     = e->def_chunk ? e->def_chunk : MOCK_CHUNK;
		} else {
			info->doi_chunk_size = e->chunk;
		}
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/* This table has no symbolic links. */
int
dfs_get_symlink_value(dfs_obj_t *obj, char *buf, uint64_t *size)
{
	(void)buf;
	ENTER("dfs_get_symlink_value");
	if (!obj || !size)
		return EINVAL;
	return EINVAL;
}

/* The arguments of the last dfs_move, for mock_last_move. */
static char last_move[4096 * 2 + 1024];

/*
 * "<parent path>|<name>|<new parent path>|<new name>|<oid is NULL: 1 or 0>"
 * of the last dfs_move call; a NULL parent prints as "(null)".
 */
size_t
mock_last_move(char *buf, size_t len)
{
	size_t n;

	pthread_mutex_lock(&lock);
	n = strlen(last_move);
	if (n >= len)
		n = len ? len - 1 : 0;
	if (len) {
		memcpy(buf, last_move, n);
		buf[n] = 0;
	}
	pthread_mutex_unlock(&lock);
	return n;
}

#ifndef OMIT_DFS_MOVE
/*
 * Move an entry, replacing a file or an empty directory under the new name.
 * Entries below a moved directory follow it.
 */
int
dfs_move(dfs_t *dfs, dfs_obj_t *parent, const char *name, dfs_obj_t *new_parent,
	 const char *new_name, daos_obj_id_t *oid)
{
	const char *dir, *new_dir;
	char        from[4096], to[4096];
	int         rc;

	ENTER("dfs_move");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (dfs->ro)
		return EPERM;
	pthread_mutex_lock(&lock);
	snprintf(last_move, sizeof(last_move), "%s|%s|%s|%s|%d", parent ? parent->path : "(null)",
		 name ? name : "(null)", new_parent ? new_parent->path : "(null)",
		 new_name ? new_name : "(null)", oid == NULL);
	rc = parent_path(parent, &dir);
	if (rc == 0)
		rc = child(from, dir, name);
	if (rc == 0)
		rc = parent_path(new_parent, &new_dir);
	if (rc == 0)
		rc = child(to, new_dir, new_name);
	struct entry *src = rc ? NULL : find(from);
	if (rc == 0 && !src)
		rc = ENOENT;
	struct entry *dst = rc ? NULL : find(to);
	if (rc == 0 && dst && dst != src) {
		if (S_ISDIR(dst->mode)) {
			if (!S_ISDIR(src->mode))
				rc = EINVAL;
			for (size_t i = 0; rc == 0 && i < nents; i++)
				if (is_below(ents[i].path, to))
					rc = ENOTEMPTY;
		}
		if (rc == 0) {
			del(dst);
			src = find(from);
		}
	}
	if (rc == 0 && strcmp(from, to) != 0) {
		size_t n = strlen(from);

		for (size_t i = 0; i < nents; i++) {
			char moved[4096 * 2];

			if (&ents[i] != src && !is_below(ents[i].path, from))
				continue;
			snprintf(moved, sizeof(moved), "%s%s", to, ents[i].path + n);
			free(ents[i].path);
			ents[i].path = strdup(moved);
		}
	}
	pthread_mutex_unlock(&lock);
	return rc;
}
#endif

/*
 * The setters of the defaults of a directory. As libdfs: only a directory
 * has them (ENOTSUP), and the flags are not used.
 */
int
dfs_obj_set_oclass(dfs_t *dfs, dfs_obj_t *obj, int flags, uint32_t cid)
{
	int rc;

	(void)flags;
	ENTER("dfs_obj_set_oclass");
	EVENT();
	if (!dfs || !obj)
		return EINVAL;
	if (!S_ISDIR(obj->mode))
		return ENOTSUP;
	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (e)
		e->def_cid = cid;
	pthread_mutex_unlock(&lock);
	return rc;
}

int
dfs_obj_set_chunk_size(dfs_t *dfs, dfs_obj_t *obj, int flags, uint64_t csize)
{
	int rc;

	(void)flags;
	ENTER("dfs_obj_set_chunk_size");
	EVENT();
	if (!dfs || !obj)
		return EINVAL;
	if (!S_ISDIR(obj->mode))
		return ENOTSUP;
	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (e)
		e->def_chunk = csize;
	pthread_mutex_unlock(&lock);
	return rc;
}

/* The arguments of the last dfs_osetattr, for mock_last_setattr. */
static char last_setattr[4096 + 128];

/* "<path of the handle>|<flags>|<st_gid>" of the last dfs_osetattr call. */
size_t
mock_last_setattr(char *buf, size_t len)
{
	size_t n;

	pthread_mutex_lock(&lock);
	n = strlen(last_setattr);
	if (n >= len)
		n = len ? len - 1 : 0;
	if (len) {
		memcpy(buf, last_setattr, n);
		buf[n] = 0;
	}
	pthread_mutex_unlock(&lock);
	return n;
}

/* Every entry that is there now belongs to the group gid. */
void
mock_set_group(unsigned gid)
{
	pthread_mutex_lock(&lock);
	for (size_t i = 0; i < nents; i++)
		ents[i].gid = (gid_t)gid;
	pthread_mutex_unlock(&lock);
}

/* Only DFS_SET_ATTR_GID, which the crate sets to the group the entry has. */
int
dfs_osetattr(dfs_t *dfs, dfs_obj_t *obj, struct stat *stbuf, int flags)
{
	int rc;

	ENTER("dfs_osetattr");
	EVENT();
	if (!dfs || !obj || !stbuf)
		return EINVAL;
	if (dfs->ro || (obj->flags & O_ACCMODE) == O_RDONLY)
		return EPERM;
	if (flags != 1 << 5)
		return EINVAL;
	pthread_mutex_lock(&lock);
	snprintf(last_setattr, sizeof(last_setattr), "%s|%d|%u", obj->path, flags,
		 (unsigned)stbuf->st_gid);
	struct entry *e = obj_entry(obj, &rc);
	if (e) {
		e->gid = stbuf->st_gid;
		fill(e, stbuf);
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

/* The arguments of the last dfs_punch, for mock_last_punch. */
static char last_punch[4096 + 128];

/* "<path>|<offset>|<len>" of the last dfs_punch call. */
size_t
mock_last_punch(char *buf, size_t len)
{
	size_t n;

	pthread_mutex_lock(&lock);
	n = strlen(last_punch);
	if (n >= len)
		n = len ? len - 1 : 0;
	if (len) {
		memcpy(buf, last_punch, n);
		buf[n] = 0;
	}
	pthread_mutex_unlock(&lock);
	return n;
}

/*
 * As libdfs: a length of all ones sets the size; a range that covers the
 * end truncates to the offset; a range inside the file is zeroed.
 */
int
dfs_punch(dfs_t *dfs, dfs_obj_t *obj, uint64_t offset, uint64_t len)
{
	int rc;

	ENTER("dfs_punch");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (dfs->ro)
		return EPERM;
	if (!obj || !S_ISREG(obj->mode))
		return EINVAL;
	if ((obj->flags & O_ACCMODE) == O_RDONLY)
		return EPERM;
	pthread_mutex_lock(&lock);
	snprintf(last_punch, sizeof(last_punch), "%s|%llu|%llu", obj->path,
		 (unsigned long long)offset, (unsigned long long)len);
	struct entry *e = obj_entry(obj, &rc);
	if (e) {
		uint64_t hi = offset + len < offset ? UINT64_MAX : offset + len;

		if (len == 0 && offset < e->size) {
			/* libdaos never returns from this; fail it here. */
			rc = EIO;
		} else if (len == UINT64_MAX) {
			if (offset > e->size) {
				e->data = realloc(e->data, offset);
				memset(e->data + e->size, 0, offset - e->size);
			}
			e->size = offset;
		} else if (e->size <= offset) {
			/* nothing behind the end */
		} else if (e->size <= hi) {
			e->size = offset;
		} else {
			memset(e->data + offset, 0, len);
		}
	}
	pthread_mutex_unlock(&lock);
	return rc;
}

#ifdef WITH_CONNECT_SNAP
/* Present only so that the crate takes this library for DAOS 2.8. */
int
dfs_connect_snap(const char *pool, const char *sys, const char *cont, int flags, uint64_t epoch,
		 const char *name, dfs_t **dfs)
{
	(void)pool;
	(void)sys;
	(void)cont;
	(void)flags;
	(void)epoch;
	(void)name;
	(void)dfs;
	return ENOTSUP;
}
#endif

#ifndef OMIT_DFS_READDIRPLUS
/* When set, the next dfs_readdirplus fails in the middle of its batch. */
static int readdirplus_partial;

void
mock_readdirplus_fail_in_batch(int on)
{
	pthread_mutex_lock(&lock);
	readdirplus_partial = on;
	pthread_mutex_unlock(&lock);
}

/*
 * As libdfs: names and stat buffers are filled side by side, and *nr is
 * written only on success. A failure in the middle of a batch leaves the
 * anchor past the whole batch and the first entry filled.
 */
int
dfs_readdirplus(dfs_t *dfs, dfs_obj_t *obj, daos_anchor_t *anchor, uint32_t *nr,
		struct dirent *dirs, struct stat *stbufs)
{
	int rc;

	ENTER("dfs_readdirplus");
	EVENT();
	if (!dfs)
		return EINVAL;
	if (!obj || !S_ISDIR(obj->mode))
		return ENOTDIR;
	if (*nr == 0)
		return 0;
	if (!dirs || !anchor)
		return EINVAL;
	pthread_mutex_lock(&lock);
	struct entry *e = obj_entry(obj, &rc);
	if (!e) {
		pthread_mutex_unlock(&lock);
		return rc;
	}
	int            ec    = mock_class_is_ec(e->cid >> 24);
	size_t         cap   = nents + 1;
	struct entry **found = calloc(cap, sizeof(*found));
	char         **names = calloc(cap, sizeof(char *));
	size_t        *lens  = calloc(cap, sizeof(*lens));
	size_t         count = 0;
	size_t         skip  = strcmp(obj->path, "/") == 0 ? 1 : strlen(obj->path) + 1;
	for (size_t i = 0; i < nents; i++)
		if (is_child(ents[i].path, obj->path))
			names[count++] = ents[i].path + skip;
	qsort(names, count, sizeof(char *), cmp_str);
	for (size_t i = 0; i < count; i++) {
		char path[4096];

		child(path, obj->path, names[i]);
		found[i] = find(path);
		lens[i]  = strlen(names[i]);
	}
	int      partial    = readdirplus_partial;
	uint32_t got        = 0;
	readdirplus_partial = 0;
	rc                  = 0;
	while (rc == 0 && anchor->da_type != DAOS_ANCHOR_TYPE_EOF && got < *nr) {
		size_t   first, n;
		uint64_t need;

		rc = mock_list_begin(anchor, ec, 1);
		if (rc)
			break;
		if (mock_list_page(anchor, (const void *const *)names, lens, count, *nr - got,
				   (size_t)*nr * 255, &first, &n, &need)) {
			rc = E2BIG;
			break;
		}
		for (size_t i = first; i < first + n && rc == 0; i++) {
			snprintf(dirs[got].d_name, sizeof(dirs[got].d_name), "%s", names[i]);
			if (stbufs)
				fill(found[i], &stbufs[got]);
			got++;
			if (partial)
				rc = EIO;
		}
	}
	if (rc == 0)
		*nr = got;
	free(lens);
	free(found);
	free(names);
	pthread_mutex_unlock(&lock);
	return rc;
}
#endif

#ifndef OMIT_DFS_QUERY
int
dfs_query(dfs_t *dfs, dfs_attr_t *attr)
{
	ENTER("dfs_query");
	EVENT();
	if (!dfs || !attr)
		return EINVAL;
	*attr = dfs->attr;
	return 0;
}
#endif
