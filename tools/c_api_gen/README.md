# RocksDB C API Code Generation

This directory generates the mechanical parts of RocksDB's C API from the C++
public headers, following the C API conventions in `include/rocksdb/c.h` /
`db/c.cc`.

The intent is **not** to automatically wrap arbitrary C++ APIs. Instead, the
goal is to reduce maintenance burden for the parts of the C API that are
already highly mechanical today.

## Why a semi-automated approach

RocksDB's C API follows stable conventions that downstream users rely on:

- opaque handle types like `rocksdb_t*`, `rocksdb_transaction_t*`
- `Status` translated to `char** errptr`
- `Slice` translated to `const char*` + `size_t`
- binary/string results either copied into a `malloc()`ed buffer the caller
  frees, or borrowed from the object (`const char*` plus length, or
  `rocksdb_slice_t`) where the signature says so
- booleans represented as `unsigned char`
- `rocksdb_<object>_<verb>[_cf][_with_ts]` naming

These conventions are valuable and should remain the source of truth for the
generated code.

At the same time, the C++ public API includes features that are poor fits for
fully automatic wrapper generation:

- callback-backed polymorphic types (`Comparator`, `MergeOperator`, etc.)
- complex object construction/open flows
- ownership-transferring factory setters
- vector-heavy marshalling APIs like the `MultiGet` family
- virtual extension points and custom bridging logic

For those cases, hand-designed wrappers remain the right tool.

## Why the spec-driven generator still exists

The spec-driven generator is still needed for wrappers whose C shape cannot be
reliably inferred from the C++ declaration alone.

Yes, this means `spec.json` is manually maintained. That is intentional. The
goal is not to eliminate human decisions; the goal is to stop hand-writing the
same declaration/definition boilerplate once those decisions have been made.

For many wrappers, someone still has to decide:

- the C function name and parameter order
- whether a C++ `Status` becomes `char** errptr`
- whether default C++ objects should be synthesized, such as `ReadOptions()`
- how ownership and lifetime should work for pointers, factories, and callbacks
- how vectors, maps, and option collections should be flattened into C
- whether the C API should intentionally differ from the C++ API shape

Those are API design choices, not mechanical translations. The spec-driven
path keeps those choices explicit while still generating consistent boilerplate.

Backward compatibility with the existing hand-written C API is one input, but
it is not the primary reason this layer exists. Even for brand-new wrappers, we
still need an explicit policy layer for non-trivial C bindings.

## What is generated

Three generators share the work. Each owns the declaration in `c.h` and the
definition in `c.cc` of every function it generates.

1. **Public struct fields** (`auto_simple_bindings.py`): setters and getters for
   the scalar, enum, string and chrono fields of the managed option and
   metadata structs, discovered from the C++ headers. A new field gets its
   bindings at the next regeneration.
   - `rocksdb_options_set_create_if_missing`, `rocksdb_readoptions_set_fill_cache`
   - `rocksdb_flushjobinfo_cf_name`, `rocksdb_flushjobinfo_largest_seqno`

2. **Handle methods and lifecycle** (`handle_bindings.py` + `handles.json`):
   C functions that forward to one C++ member function of the object a handle
   wraps, plus trivial `create` (`return new H;`) and `destroy` (`delete h;`)
   functions and the definition of each handle struct that holds only `rep`.
   The C signature comes from the C++ declaration; `handles.json` records only
   what the declaration cannot decide (which overload, bound arguments,
   borrowed or copied string results, ABI pins).
   - `rocksdb_writebatch_put`, `rocksdb_iter_seek`, `rocksdb_iter_key`
   - `rocksdb_put_cf`, `rocksdb_transaction_commit`, `rocksdb_flush_wal`

3. **Explicit spec** (`generate_c_api.py` + `spec.json`): wrappers whose call
   expression is written out by hand, such as `rocksdb_destroy_db` and the
   nested `compression_opts` accessors.

Everything else in `c_base.h` / `c_base.cc` is hand-written: functions with
more than one statement of logic, NULL-tolerant arguments, ownership transfer,
callbacks, vectors, or a C shape that intentionally differs from the C++ one.

The field generator runs before the handle generator. Each one fails when a
function it generates also exists somewhere else, so each needs the other's
function names: the handle generator reads the field generator's fragments,
which are fresh by then, while the field generator takes the handle functions
from `handles.json`, because the handle fragments on disk can still be from
the previous run.

## What should remain manual

These families should stay hand-written unless a future design adds a much
richer generator:

- comparators / merge operators / compaction filters / event listeners
- compaction service wrappers
- openers and constructors that build vectors/maps of descriptors/options
- `MultiGet` / batched `MultiGet` families
- wrappers involving `std::shared_ptr` / `std::unique_ptr` ownership transfer
- C APIs whose behavior intentionally differs from the C++ API shape

## Design principles

### 1. Keep the current C API conventions

The code generator should not invent a new style. It should emit code that
looks like today's hand-written wrappers:

- `SaveError(errptr, ...)`
- `Slice(key, key_len)`
- direct field assignments for plain option setters
- same function names and signatures

### 2. Let auto-discovery handle the simple direct cases

For a set of mechanically mappable public structs, the generator discovers
the public fields directly from the C++ headers and owns their C bindings, both
the declaration in `c.h` and the definition in `c.cc`. A hand-written binding
for such a field in `c_base.h` / `c_base.cc` fails regeneration, so the
generated and hand-written layers never overlap. When an already-shipped
binding has a C type that differs from the natural mapping, pin it in
`abi_type_overrides.json` instead of hand-writing it.

Today this strict auto-discovery path is used for:

- simple `ReadOptions` scalar / enum fields
- simple scalar / enum fields across selected public option structs
- simple metadata fields on listener/job-info structs
- simple metadata view structs such as table-properties and compaction metadata

For those managed families, unsupported or intentionally deferred fields must
be explicitly recorded in `auto_simple_bindings_blocklist.json` rather than
being skipped silently. Anything outside those families remains hand-written.

### 3. Derive method wrappers from the C++ declaration

A C function that forwards to one C++ member function is listed in
`handles.json` under the handle it takes first. `handle_bindings.py` looks the
method up with clang and maps each parameter and the result with the
conventions documented at the top of that file. The lookup models the subset
of C++ member name lookup the bindings need:

- a declaration in a class, of any access, hides every base overload of that
  name; a function template hides too but is never bound
- `using Base::name;` brings back `Base`'s overloads and no other base's, with
  the access of the using-declaration, so a public one also makes `Base`'s
  protected overloads callable
- otherwise lookup continues in the base classes, public or not, and a base
  member's access is capped by the inheritance (a private base's members are
  not callable)
- const and non-const overloads with the same parameters stay distinct, and
  the generator picks the one the call resolves to: the const one when the
  C++ object is const (a rep that points to a `const` type, or a by-value rep
  with a const handle parameter), else the non-const one

Only overloads that are public in the handle's class are bound. Generation
fails rather than guessing when a name is found through more than one base
(including one virtual base reached along two paths, which C++ accepts) or an
overload is ref-qualified (`&` / `&&`).

The wrapper passes a pointer and length as a `Slice` without copying the
bytes. For a C++ `std::string` parameter, it copies the C string into a
temporary. The `borrow` and `slice` result policies return a view into
existing storage. The `copy` policy returns a buffer that the caller frees
with `rocksdb_free()`. A `std::string` result by value requires `copy`.

In practice:

- auto-discovery owns simple direct field coverage for selected struct families
- `handles.json` owns single-call method forwards and trivial lifecycle
  functions
- `spec.json` owns other wrappers whose call expression is spelled out
- functions with logic of their own remain hand-written

### 4. Let C++ headers decide types, not policy

The generators parse the C++ headers with clang, so a C signature follows the
C++ declaration it forwards to, and `check_api_compatibility.py` fails when a
C++ change would change a shipped C signature. The C names, ownership, and
error-handling policy stay explicit in `handles.json` and `spec.json`.

## Files

Source templates (hand-written; NOT user-includable and NOT compiled directly):

- `c_base.h`
  - hand-written template for `include/rocksdb/c.h`; the generated `.h.inc`
    fragments are inlined into it to produce the self-contained public header
- `c_base.cc`
  - hand-written template for `db/c.cc`; the generated `.cc.inc` fragments are
    inlined into it to produce the compiled implementation

Generators and inputs:

- `spec.json`
  - declarative input for the spec-driven generator
- `generate_c_api.py`
  - emits header/source fragments from the spec
- `auto_simple_bindings.py`
  - auto-discovers simple public field bindings and generates checked-in
    `.inc` files for them
- `auto_simple_bindings_blocklist.json`
  - checked-in exceptions for auto-managed fields that are intentionally manual
    or temporarily deferred
- `abi_type_overrides.json`
  - per-function C type pins so already-shipped wrappers keep their historical
    C signature even when the C++ field type maps to a different C type
- `handle_bindings.py`
  - generates handle struct definitions, lifecycle functions and method
    forwards from `handles.json`
- `handles.json`
  - one entry per C handle type: the C++ type of `rep`, its create/destroy
    functions and its method bindings
- `regen_all.py`
  - orchestrates the generators and inlines the fragments into `c.h` / `c.cc`

Verification (run by `make check-c-api-gen` and in CI):

- `check_api_completeness.py`
  - asserts every declared public C function has exactly one definition
    (dependency-free; guards against link-time breakage of bindings)
- `check_api_compatibility.py` + `api_compatibility_allowlist.json`
  - signature-level backward-compatibility gate against a reference revision;
    the authoritative ABI/API-stability check
- `verify_generated_up_to_date.py`
  - regenerates in a temp dir and confirms the checked-in output is current
- `c_api_gen_test.py`
  - unit tests for the generator rules (coverage policy, blocklist schema,
    ABI pins, access specifiers, handle method lookup and C mapping) and the
    equivalence normalizations
- `validate_generated_equivalence.py` + `equivalence_allowlist.json`
  - best-effort migration aid: compares generated wrapper *bodies* against a
    PRE-migration hand-written revision. Body comparison is heuristic; for
    backward-compatibility rely on `check_api_compatibility.py`.

## Toolchain requirements

Regeneration needs two external tools:

- **`clang++`** — used to dump the C++ ASTs that drive field discovery and
  method lookup. `make` passes `CLANG_CXX`, which
  `build_tools/build_detect_platform` resolves to `$CXX` if it is a clang,
  else the first of `clang++`, `clang++-21` ... `clang++-13` on `PATH`.
- **`clang-format`** — used to canonicalize the generated `.inc` fragments (and
  therefore the inlined `c.h` / `c.cc`).

The checked-in generated output is byte-reproducible only for a **pinned
clang-format version**. CI uses **clang-format-21** (see
`.github/workflows/pr-jobs.yml`); pin the same version locally so your
regeneration matches CI:

```bash
python3 tools/c_api_gen/regen_all.py --clang-format clang-format-21
# or, when running the staleness check via make:
make check-c-api-gen CLANG_FORMAT_BINARY=clang-format-21
```

If `clang++` is not installed, `make check` skips the C API staleness check
with a message instead of failing, so it still works without the codegen
toolchain. CI is the authoritative gate.

The dedicated `build-linux-clang-21-no_test_run` CI job runs this target with
`CHECK_C_API_GEN_STRICT=1`, which turns every such "skip" (missing `clang++` or
clang-format, or an unresolvable compat baseline ref) into a hard error, so the
core CI coverage cannot silently regress to a no-op:

```bash
make check-c-api-gen CHECK_C_API_GEN_STRICT=1 CLANG_FORMAT_BINARY=clang-format-21
```

## Running the generators

From the repo root, to regenerate all checked-in fragments and the inlined
`c.h` / `c.cc`:

```bash
python3 tools/c_api_gen/regen_all.py
```

This regenerates:

- the spec-driven fragments from `spec.json`
- the auto-discovered fragments produced by `auto_simple_bindings.py`
- the handle fragments produced by `handle_bindings.py` from `handles.json`
- the round-trip tests produced by `gen_roundtrip_tests.py`

To preview only the spec-driven output for one section without touching the
checked-in fragments, run `generate_c_api.py` directly with `--header-out` /
`--source-out` pointing at a scratch path (e.g. under `/tmp`).

To verify the auto-discovered checked-in output is up to date:

```bash
python3 tools/c_api_gen/auto_simple_bindings.py --check
```

To verify the full checked-in generated set is stable without relying on Git
worktree metadata:

```bash
python3 tools/c_api_gen/verify_generated_up_to_date.py
```

## Maintaining Auto-Managed Families

When a new public field is added to an auto-managed family, use this decision
process:

1. If it is a simple scalar, enum, string, or supported chrono field and the
   desired C API shape matches the existing conventions, do not hand-edit
   `include/rocksdb/c.h` or `db/c.cc`. Run `python3 tools/c_api_gen/regen_all.py`
   and let `auto_simple_bindings.py` generate the wrapper.
2. If the field needs an explicit C API design because of ownership, callbacks,
   vectors, maps, nested structs, or intentionally different C naming/behavior,
   keep it out of auto-generation by adding an entry to
   `tools/c_api_gen/auto_simple_bindings_blocklist.json` with
   `"policy": "manual"`.
3. If the field belongs to an auto-managed family but you intentionally want to
   postpone C API coverage for a short time, add a blocklist entry with
   `"policy": "deferred"` and a concrete reason. Include `tracking_issue` when
   you have one.
4. If none of the above applies, the build should fail. Extend
   `auto_simple_bindings.py`, add a spec-driven wrapper, or add a hand-written
   wrapper and then update the blocklist policy accordingly.

The blocklist is intentionally strict:

- each entry must identify the managed family and field
- each entry must have a non-empty reason
- policy must be either `manual` or `deferred`
- stale entries fail regeneration if the field disappears or is renamed
- an entry may list `functions` to leave only those C functions of the field
  to another layer (for example a legacy setter with extra behavior); the
  generator still owns the field's other bindings, and each listed function
  must exist in `c_base.h` / `c_base.cc` or `handles.json`
- non-public members are never discovered, so they need no entry

Example deferred entry:

```json
{
  "name": "ReadOptions",
  "entries": [
    {
      "field": "future_slice_option",
      "policy": "deferred",
      "reason": "Needs an explicit C buffer ownership design before exposing it.",
      "tracking_issue": "T123456789"
    }
  ]
}
```

The blocklist only applies to the auto-managed families handled by
`auto_simple_bindings.py`. It is not a substitute for `spec.json`, which still
owns non-trivial method-style wrappers. It is also unrelated to
`equivalence_allowlist.json`, which only suppresses intentional diff mismatches
in the equivalence checker.

## Adding a handle method binding

To expose a C++ member function as `rocksdb_<object>_<verb>`, add an entry to
the handle's `methods` list in `handles.json` and regenerate:

```json
{"name": "rocksdb_writebatch_put", "method": "Put", "overload": ["const Slice &", "const Slice &"], "result": "discard"}
```

`make check-format` runs clang-format on `handles.json` too, and it puts every
key and array element on its own line. Run `make format` after editing the
file.

Only `name` and `method` are required. The optional keys are:

- `overload`: the C++ parameter types, when the method is overloaded
- `arity`: call with only the first N arguments and let the rest default
- `bind`: fixed C++ arguments, e.g. `{"pri": "Env::BOTTOM"}`
- `result`: `discard` to drop a result, `borrow` / `slice` / `copy` for a
  `Slice` or string result
- `receiver_const`: the `const` of the handle parameter, see below
- `c_types`: pin a parameter's (or `return`'s) C type for ABI compatibility
- `reason`: why the entry pins `receiver_const` or `c_types`, usually the
  shipped signature it keeps
- `param_handles`: the handle to use for a parameter when several wrap its
  C++ type
- `param_names`: a C name for a parameter the C++ declaration leaves unnamed,
  keyed by its zero-based position
- `doc`: comment lines emitted above the declaration in `c.h`

Keys naming a parameter use its C++ name (or position, when unnamed). A
function listed here must not also be hand-written; regeneration fails if it
is. If the C function needs more than the one call, write it by hand in
`c_base.h` / `c_base.cc` instead.

`receiver_const` has two roles. For every rep it sets whether the handle
parameter is `const H*`; without it, the parameter follows the constness of
the C++ method. For a by-value rep (`"rep": "WriteBatch"`) the handle's
constness is also the C++ object's, so it picks between const and non-const
overloads with the same parameters, and generation asks for it when there is
such a pair. Through a pointer or smart pointer rep the pointee type decides
which overload is called, so `receiver_const` only changes the C signature.

Method pins (`receiver_const`, `c_types`) live in the method's entry here.
`abi_type_overrides.json` pins only the field generator's accessors. Give
every pin a `reason`.

Each handle entry has these keys:

- `c_type`: the C handle type, e.g. `rocksdb_writebatch_t`
- `rep`: the C++ type of its `rep` member: a value (`WriteBatch`), a pointer
  (`Iterator*`, `const Snapshot*`) or a `std::shared_ptr` / `std::unique_ptr`
- `struct`: `generated` to have the generator define the struct as
  `struct H { rep_type rep; };`, or `manual` when `c_base.cc` defines it, for
  example because it holds more than `rep`
- `var`: the name of the handle parameter in generated functions
- `create`: optional name of a `H* create(void)` that returns `new H`
- `destroy`: optional `{"name", "owns_rep", "receiver_const"}` for a destroy
  function that deletes the handle; `owns_rep` (pointer reps only) deletes
  `rep` first, and `receiver_const` makes the parameter `const H*`
- `methods`: the method bindings above

The top-level `headers` list is what the generator parses: every C++ class a
`rep`, parameter or result names must be declared by one of these headers.

To refresh the full checked-in generated set and confirm nothing changes:

```bash
python3 tools/c_api_gen/verify_generated_up_to_date.py
```

To verify active generated wrappers are equivalent to the handwritten wrappers
from a reference revision:

```bash
python3 tools/c_api_gen/validate_generated_equivalence.py --ref HEAD
```

This checks the generated fragments currently included by
`include/rocksdb/c.h` and `db/c.cc` against `HEAD:include/rocksdb/c.h` and
`HEAD:db/c.cc`. Known historical inconsistencies can be documented in
`equivalence_allowlist.json` with a reason instead of being silently ignored.
