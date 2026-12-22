// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Makes a directory of the class EC_2P1G1 in the root of a POSIX container,
// for the case multi_engine_ec_directory_listing of tests/real_daos_obj.rs.
// The crate refuses to make such a directory, so the case builds this program
// against the installed DAOS client and runs it.
//
// usage: ec_dir <pool> <container> <directory name> [<system name>]

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>

#include <daos.h>
#include <daos_fs.h>

static int
fail(const char *what, int rc)
{
	fprintf(stderr, "%s: %d\n", what, rc);
	return 1;
}

int
main(int argc, char **argv)
{
	dfs_t *dfs = NULL;
	int    cid, rc, rc2;

	if (argc != 4 && argc != 5) {
		fprintf(stderr, "usage: %s <pool> <container> <name> [<system>]\n", argv[0]);
		return 2;
	}
	rc = daos_init();
	if (rc)
		return fail("daos_init", rc);
	rc = dfs_init();
	if (rc)
		return fail("dfs_init", rc);
	cid = daos_oclass_name2id("EC_2P1G1");
	if (cid <= 0)
		return fail("daos_oclass_name2id", cid);
	rc = dfs_connect(argv[1], argc == 5 ? argv[4] : NULL, argv[2], O_RDWR, NULL, &dfs);
	if (rc)
		return fail("dfs_connect", rc);
	rc  = dfs_mkdir(dfs, NULL, argv[3], 0755, (daos_oclass_id_t)cid);
	rc2 = dfs_disconnect(dfs);
	if (rc)
		return fail("dfs_mkdir", rc);
	if (rc2)
		return fail("dfs_disconnect", rc2);
	rc = dfs_fini();
	if (rc)
		return fail("dfs_fini", rc);
	rc = daos_fini();
	if (rc)
		return fail("daos_fini", rc);
	return 0;
}
