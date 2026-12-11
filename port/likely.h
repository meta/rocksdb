//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#pragma once

#if defined(__GNUC__) && __GNUC__ >= 4
#define LIKELY(x) (__builtin_expect((x), 1))
#define UNLIKELY(x) (__builtin_expect((x), 0))
#else
#define LIKELY(x) (x)
#define UNLIKELY(x) (x)
#endif

// Keeps a function out of line. Use it for rarely run code in a hot function,
// so that the hot function stays small and the compiler inlines its callers as
// before.
#if defined(__GNUC__) || defined(__clang__)
#define ROCKSDB_NOINLINE __attribute__((__noinline__))
#elif defined(_MSC_VER)
#define ROCKSDB_NOINLINE __declspec(noinline)
#else
#define ROCKSDB_NOINLINE
#endif

// Marks a function as rarely run. The compiler keeps it out of line and puts
// it away from the hot code, so that the hot code uses fewer instruction cache
// lines. The compiler also treats a path that calls a cold function as
// unlikely, so a call site needs no LIKELY() or UNLIKELY() hint. Use it for
// code that is not on the hot path of the default configuration and would
// otherwise make a hot function larger.
#if defined(__GNUC__) || defined(__clang__)
#define ROCKSDB_COLD __attribute__((__cold__))
#else
#define ROCKSDB_COLD
#endif
