// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// The C counterpart of examples/bench: the same calls with the same sizes
// and keys, made without the crate. Prints one JSON line per result, with
// the field names of the Rust program.
//
//   bench call pool=<pool> [class=SX] [ops=2000] [round=0]
//   bench poll [us=1000] [seconds=10]       CPU time of polling an empty queue
//   bench connect pool=<pool> [class=SX] [warm=0] [minutes=10 | rounds=<n>]
//                                           connect, mount, read a file, close
//                                           (after "warm" rounds that are not
//                                           counted)
//
// Modes call and connect make a container of their own and destroy it.

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include <daos.h>
#include <daos_fs.h>

#define MIB (1 << 20)

// The pool connection of a run and the container it made. fail() destroys
// the container with them, so an error leaves nothing behind.
static struct {
	daos_handle_t poh, coh;
	dfs_t        *dfs;
	char          uuid[DAOS_UUID_STR_SIZE];
	int           connected, made;
} run_;

static int
cleanup(void)
{
	int rc, first = 0;

	if (run_.made) {
		run_.made = 0;
		rc = dfs_umount(run_.dfs);
		first = first ? first : rc;
		rc = daos_cont_close(run_.coh, NULL);
		first = first ? first : rc;
		// Forced: after an error handles may be open.
		rc = daos_cont_destroy(run_.poh, run_.uuid, 1, NULL);
		if (rc)
			fprintf(stderr, "container %s is left: %d\n", run_.uuid, rc);
		first = first ? first : rc;
	}
	if (run_.connected) {
		run_.connected = 0;
		rc = daos_pool_disconnect(run_.poh, NULL);
		first = first ? first : rc;
	}
	return first;
}

static void
fail(int line, const char *what, int rc)
{
	fprintf(stderr, "%s:%d: %s: %d\n", __FILE__, line, what, rc);
	cleanup();
	exit(1);
}

#define CHECK(call)                                                                                \
	do {                                                                                       \
		int rc_ = (call);                                                                  \
		if (rc_)                                                                           \
			fail(__LINE__, #call, rc_);                                                \
	} while (0)

static int    argc_;
static char **argv_;

static const char *
arg(const char *key, const char *dflt)
{
	size_t n = strlen(key);
	int    i;

	for (i = 2; i < argc_; i++)
		if (strncmp(argv_[i], key, n) == 0 && argv_[i][n] == '=')
			return argv_[i] + n + 1;
	return dflt;
}

static uint64_t
now(void)
{
	struct timespec t;

	clock_gettime(CLOCK_MONOTONIC, &t);
	return (uint64_t)t.tv_sec * 1000000000ull + t.tv_nsec;
}

static double
secs(struct timeval t)
{
	return t.tv_sec + t.tv_usec / 1e6;
}

static int
cmp(const void *a, const void *b)
{
	uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;

	return x < y ? -1 : x > y;
}

static uint64_t
percentile(const uint64_t *v, size_t n, size_t p)
{
	size_t i = (n * p + 99) / 100;

	return v[i ? i - 1 : 0];
}

struct part {
	uint64_t      t0;
	struct rusage u0;
	uint64_t     *lat;
	size_t        n;
};

static void
begin(struct part *p)
{
	p->n = 0;
	getrusage(RUSAGE_SELF, &p->u0);
	p->t0 = now();
}

static void
report(struct part *p, const char *what, size_t size)
{
	double        s = (now() - p->t0) / 1e9;
	struct rusage u;
	const char   *commit = getenv("BENCH_COMMIT"), *ver = getenv("DAOS_VERSION");

	getrusage(RUSAGE_SELF, &u);
	qsort(p->lat, p->n, sizeof(*p->lat), cmp);
	printf("{\"mode\":\"call\",\"commit\":\"%s\",\"daos\":\"%s\",\"lang\":\"c\",\"class\":\"%s\","
	       "\"round\":%s,\"what\":\"%s\",\"size\":%zu,\"ops\":%zu,\"seconds\":%.6f,"
	       "\"ops_per_s\":%.1f,\"mib_per_s\":%.2f,\"mean_ns\":%.0f,\"p50_ns\":%ju,"
	       "\"p99_ns\":%ju,\"cpu_user_s\":%.4f,\"cpu_sys_s\":%.4f,\"ctx_voluntary\":%ld,"
	       "\"ctx_involuntary\":%ld}\n",
	       commit ? commit : "", ver ? ver : "", arg("class", "SX"), arg("round", "0"), what,
	       size, p->n, s, p->n / s, p->n * (double)size / MIB / s, s * 1e9 / p->n,
	       (uintmax_t)percentile(p->lat, p->n, 50), (uintmax_t)percentile(p->lat, p->n, 99),
	       secs(u.ru_utime) - secs(p->u0.ru_utime), secs(u.ru_stime) - secs(p->u0.ru_stime),
	       u.ru_nvcsw - p->u0.ru_nvcsw, u.ru_nivcsw - p->u0.ru_nivcsw);
	fflush(stdout);
}

// The pool, and a new POSIX container with redundancy factor 0 in it.
static void
make(void)
{
	dfs_attr_t   attr = {0};
	daos_prop_t *prop;
	uuid_t       u;

	CHECK(daos_pool_connect(arg("pool", getenv("DAOS_POOL")), NULL, DAOS_PC_RW, &run_.poh, NULL,
				NULL));
	run_.connected = 1;
	prop           = daos_prop_alloc(1);
	CHECK(prop == NULL);
	prop->dpp_entries[0].dpe_type = DAOS_PROP_CO_REDUN_FAC;
	prop->dpp_entries[0].dpe_val  = DAOS_PROP_CO_REDUN_RF0;
	attr.da_props                 = prop;
	CHECK(dfs_cont_create(run_.poh, &u, &attr, &run_.coh, &run_.dfs));
	uuid_unparse(u, run_.uuid);
	run_.made = 1;
	daos_prop_free(prop);
	fprintf(stderr, "container %s\n", run_.uuid);
}

// The bytes of operation i, as in the Rust program: never 0.
static int
one_byte(size_t i)
{
	return i % 251 + 1;
}

static int
wrong(const char *buf, size_t len, int b)
{
	size_t i;

	for (i = 0; i < len; i++)
		if ((unsigned char)buf[i] != b)
			return 1;
	return 0;
}

static daos_oclass_id_t
class_id(void)
{
	int cid = daos_oclass_name2id(arg("class", "SX"));

	if (cid <= 0) {
		fprintf(stderr, "unknown class\n");
		exit(1);
	}
	return cid;
}

static void
mode_call(void)
{
	size_t         ops = strtoul(arg("ops", "2000"), NULL, 10), i;
	daos_handle_t  oh;
	char           akey[32], (*keys)[32];
	dfs_obj_t     *f;
	static char    buf[4096];
	d_iov_t        iov;
	d_sg_list_t    sgl = {.sg_nr = 1, .sg_iovs = &iov};
	daos_obj_id_t  oid = {0};
	uint64_t       lo;
	struct part    p;
	const size_t   sizes[] = {4096, 1};
	int            k;

	if (ops == 0) {
		fprintf(stderr, "ops must be above 0\n");
		exit(1);
	}
	class_id();
	p.lat = calloc(ops, sizeof(*p.lat));
	keys  = calloc(ops, sizeof(*keys));
	CHECK(p.lat == NULL || keys == NULL);
	make();
	for (i = 0; i < ops; i++)
		snprintf(keys[i], sizeof(keys[i]), "key-%08zu", i);
	CHECK(dfs_open(run_.dfs, NULL, "call", S_IFREG | 0644, O_RDWR | O_CREAT | O_EXCL, class_id(), MIB,
		       NULL, &f));
	begin(&p);
	for (i = 0; i < ops; i++) {
		uint64_t t;

		memset(buf, one_byte(i), sizeof(buf));
		t = now();
		d_iov_set(&iov, buf, sizeof(buf));
		CHECK(dfs_write(run_.dfs, f, &sgl, i * 4096, NULL));
		p.lat[p.n++] = now() - t;
	}
	report(&p, "file_write", 4096);
	begin(&p);
	for (i = 0; i < ops; i++) {
		uint64_t    t;
		daos_size_t n = 0;

		memset(buf, 0, sizeof(buf));
		t = now();
		d_iov_set(&iov, buf, sizeof(buf));
		CHECK(dfs_read(run_.dfs, f, &sgl, i * 4096, &n, NULL));
		p.lat[p.n++] = now() - t;
		CHECK(n != 4096);
		CHECK(wrong(buf, 4096, one_byte(i)));
	}
	report(&p, "file_read", 4096);
	CHECK(dfs_release(f));

	CHECK(daos_cont_alloc_oids(run_.coh, 1, &lo, NULL));
	oid.lo = lo;
	CHECK(daos_obj_generate_oid(run_.coh, &oid, DAOS_OT_MULTI_HASHED, class_id(), 0, 0));
	CHECK(daos_obj_open(run_.coh, oid, DAOS_OO_RW, &oh, NULL));
	for (k = 0; k < 2; k++) {
		size_t len = sizes[k];
		int    put;

		snprintf(akey, sizeof(akey), "a-%zu-%s", len, arg("round", "0"));
		for (put = 1; put >= 0; put--) {
			begin(&p);
			for (i = 0; i < ops; i++) {
				uint64_t   t;
				daos_key_t dkey;
				daos_iod_t iod = {0};

				memset(buf, put ? one_byte(i) : 0, len);
				t = now();
				d_iov_set(&dkey, keys[i], strlen(keys[i]));
				d_iov_set(&iod.iod_name, akey, strlen(akey));
				iod.iod_nr   = 1;
				iod.iod_type = DAOS_IOD_SINGLE;
				iod.iod_size = put ? len : DAOS_REC_ANY;
				d_iov_set(&iov, buf, len);
				sgl.sg_nr_out = 0;
				if (put)
					CHECK(daos_obj_update(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod,
							      &sgl, NULL));
				else
					CHECK(daos_obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod,
							     &sgl, NULL, NULL));
				p.lat[p.n++] = now() - t;
				CHECK(iod.iod_size != len);
				CHECK(wrong(buf, len, one_byte(i)));
			}
			report(&p, put ? "put_single" : "get_single", len);
		}
	}
	CHECK(daos_obj_close(oh, NULL));
	CHECK(cleanup());
	free(keys);
	free(p.lat);
}

static void
mode_poll(void)
{
	int64_t       us      = strtoll(arg("us", "1000"), NULL, 10);
	double        seconds = strtod(arg("seconds", "10"), NULL);
	daos_handle_t eq;
	daos_event_t *evs[16];
	struct rusage u0, u1;
	uint64_t      t0, n = 0;
	double        wall;

	CHECK(daos_eq_create(&eq));
	getrusage(RUSAGE_SELF, &u0);
	t0 = now();
	while ((now() - t0) / 1e9 < seconds) {
		CHECK(daos_eq_poll(eq, 0, us, 16, evs));
		n++;
	}
	wall = (now() - t0) / 1e9;
	getrusage(RUSAGE_SELF, &u1);
	printf("{\"mode\":\"poll\",\"lang\":\"c\",\"slice_us\":%jd,\"polls\":%ju,\"cpu_per_s\":%.4f}\n",
	       (intmax_t)us, (uintmax_t)n,
	       (secs(u1.ru_utime) - secs(u0.ru_utime) + secs(u1.ru_stime) - secs(u0.ru_stime)) / wall);
	CHECK(daos_eq_destroy(eq, 0));
}

static double
rss_mib(void)
{
	long  size, res = 0;
	FILE *f = fopen("/proc/self/statm", "r");

	CHECK(!f);
	CHECK(fscanf(f, "%ld %ld", &size, &res) != 2);
	fclose(f);
	return res * (double)sysconf(_SC_PAGESIZE) / MIB;
}

// One round of connect: read-only connections of its own.
static void
reconnect(void)
{
	static char   buf[65536];
	daos_handle_t p, c;
	dfs_t        *d;
	dfs_obj_t    *f;
	d_iov_t       iov;
	d_sg_list_t   sgl = {.sg_nr = 1, .sg_iovs = &iov};
	daos_size_t   n   = 0;

	CHECK(daos_pool_connect(arg("pool", getenv("DAOS_POOL")), NULL, DAOS_PC_RO, &p, NULL, NULL));
	CHECK(daos_cont_open(p, run_.uuid, DAOS_COO_RO, &c, NULL, NULL));
	CHECK(dfs_mount(p, c, O_RDONLY, &d));
	CHECK(dfs_open(d, NULL, "fixed", S_IFREG, O_RDONLY, 0, 0, NULL, &f));
	memset(buf, 0, sizeof(buf));
	d_iov_set(&iov, buf, sizeof(buf));
	CHECK(dfs_read(d, f, &sgl, 0, &n, NULL));
	CHECK(n != sizeof(buf));
	CHECK(wrong(buf, sizeof(buf), one_byte(0)));
	CHECK(dfs_release(f));
	CHECK(dfs_umount(d));
	CHECK(daos_cont_close(c, NULL));
	CHECK(daos_pool_disconnect(p, NULL));
}

static void
connect_line(const char *what, uint64_t t0, uint64_t rounds)
{
	printf("{\"mode\":\"connect\",\"lang\":\"c\",\"what\":\"%s\",\"minute\":%.2f,"
	       "\"rss_mib\":%.2f,\"reconnects\":%ju}\n",
	       what, (now() - t0) / 60e9, rss_mib(), (uintmax_t)rounds);
	fflush(stdout);
}

static void
mode_connect(void)
{
	double      minutes = strtod(arg("minutes", "10"), NULL);
	uint64_t    warm    = strtoull(arg("warm", "0"), NULL, 10);
	uint64_t    limit   = strtoull(arg("rounds", "0"), NULL, 10);
	uint64_t    t0, next = 10, rounds = 0, i;
	static char buf[65536];
	dfs_obj_t  *f;
	d_iov_t     iov;
	d_sg_list_t sgl = {.sg_nr = 1, .sg_iovs = &iov};

	class_id();
	make();
	memset(buf, one_byte(0), sizeof(buf));
	d_iov_set(&iov, buf, sizeof(buf));
	CHECK(dfs_open(run_.dfs, NULL, "fixed", S_IFREG | 0644, O_RDWR | O_CREAT, class_id(), 0, NULL,
		       &f));
	CHECK(dfs_write(run_.dfs, f, &sgl, 0, NULL));
	CHECK(dfs_release(f));
	for (i = 0; i < warm; i++)
		reconnect();
	t0 = now();
	connect_line("start", t0, 0);
	while (limit ? rounds < limit : (now() - t0) / 60e9 < minutes) {
		reconnect();
		rounds++;
		if ((now() - t0) / 1e9 >= next) {
			connect_line("run", t0, rounds);
			next += 10;
		}
	}
	connect_line("end", t0, rounds);
	CHECK(cleanup());
}

int
main(int argc, char **argv)
{
	argc_ = argc;
	argv_ = argv;
	if (argc < 2) {
		fprintf(stderr, "usage: bench call|poll|connect [key=value ...]\n");
		return 2;
	}
	CHECK(daos_init());
	CHECK(dfs_init());
	if (strcmp(argv[1], "call") == 0)
		mode_call();
	else if (strcmp(argv[1], "poll") == 0)
		mode_poll();
	else if (strcmp(argv[1], "connect") == 0)
		mode_connect();
	else {
		fprintf(stderr, "unknown mode %s\n", argv[1]);
		return 2;
	}
	CHECK(dfs_fini());
	CHECK(daos_fini());
	return 0;
}
