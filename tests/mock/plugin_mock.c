// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Stand-in for a network plugin of mercury (libna_plugin_ofi.so), used by
// tests/dlopen_mock.rs: a library with one function. It is built under two
// names, one of a plugin and one that is none.

int plugin_answer(void);

int
plugin_answer(void)
{
	return 42;
}
