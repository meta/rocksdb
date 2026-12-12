#  Copyright (c) Meta Platforms, Inc. and affiliates.
#  This source code is licensed under both the GPLv2 (found in the COPYING file in the root directory)
#  and the Apache 2.0 License (found in the LICENSE.Apache file in the root directory).

#!/usr/bin/env python3
"""Generate C API bindings for opaque handle types from handles.json.

Each C handle (`rocksdb_iterator_t`, `rocksdb_writebatch_t`, ...) wraps one
C++ object in a `rep` member. handles.json records, per handle:

- the C++ type of `rep`, and whether this generator defines the struct
- trivial lifecycle functions (`return new H;`, `delete h;`)
- methods: C functions that forward to one C++ member function

The C signature of a method is derived from the C++ declaration
(parsed with clang), using the C API conventions:

  C++ parameter                  C parameters             C++ argument
  -----------------------------  -----------------------  ------------------
  const Slice& / Slice           const char* x, size_t    Slice(x, x_len)
                                 x_len
  bool                           unsigned char            x
  arithmetic / typedef of one    same type                x
  enum                           int                      static_cast<E>(x)
  const std::string&             const char*              std::string(x)
  handle rep (value, pointer,    H* / const H*            x->rep, &x->rep,
  reference, smart pointer)                               *x->rep, ...

  C++ result                     C result
  -----------------------------  ---------------------------------------
  Status / IOStatus              void, plus a trailing `char** errptr`
  bool                           unsigned char
  arithmetic / typedef of one    same type
  enum                           int (widened with lossless_cast)
  Slice / const std::string&     const char* (borrowed, `result: borrow`) or
                                 malloc()ed char* (`result: copy`), plus a
                                 trailing `size_t* len`; or a borrowed
                                 rocksdb_slice_t (`result: slice`)
  std::string by value           malloc()ed char* (`result: copy`) only
  anything                       void, with `result: discard`

Everything the conventions cannot decide is explicit in the entry: which
overload, parameters bound to fixed values, whether a string result is
borrowed or copied, and C types pinned for ABI compatibility. A Slice wraps the
input bytes without copying them. A std::string parameter needs a temporary
copy. Only `result: copy` allocates a buffer for the caller.

Like the auto-discovered field bindings, every function named here is owned by
this generator: a declaration or definition of the same name in c_base.h /
c_base.cc or another generated fragment fails generation.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from generate_c_api import format_signature, iter_json_docs, write_if_changed
from validate_generated_equivalence import extract_function_decls, extract_function_defs

ROOT = Path(__file__).resolve().parents[2]
HANDLES_PATH = ROOT / "tools/c_api_gen/handles.json"
TEMPLATE_ROOT = ROOT / "tools/c_api_gen"
GENERATED_ROOT = ROOT / "c_api_gen"
STRUCTS_OUT = GENERATED_ROOT / "c_generated_handle_structs.cc.inc"
HEADER_OUT = GENERATED_ROOT / "c_generated_handles.h.inc"
SOURCE_OUT = GENERATED_ROOT / "c_generated_handles.cc.inc"
OWN_OUTPUTS = {STRUCTS_OUT.name, HEADER_OUT.name, SOURCE_OUT.name}

SCHEMA_VERSION = 1
HANDLE_KEYS = {"c_type", "rep", "struct", "var", "create", "destroy", "methods"}
METHOD_KEYS = {
    "name",
    "method",
    "overload",
    "arity",
    "bind",
    "result",
    "receiver_const",
    "c_types",
    "param_handles",
    "param_names",
    "doc",
    "reason",
}

# C types that a C++ parameter or result of the same spelling maps to as-is.
C_SCALARS = frozenset(
    {
        "char",
        "signed char",
        "unsigned char",
        "short",
        "unsigned short",
        "int",
        "unsigned int",
        "long",
        "unsigned long",
        "long long",
        "unsigned long long",
        "int8_t",
        "int16_t",
        "int32_t",
        "int64_t",
        "uint8_t",
        "uint16_t",
        "uint32_t",
        "uint64_t",
        "size_t",
        "float",
        "double",
    }
)
SLICE_TYPES = frozenset({"const Slice &", "Slice", "const Slice"})
STRING_PARAM_TYPES = frozenset({"const std::string &", "const std::string"})
STATUS_TYPES = frozenset({"Status", "IOStatus"})
STRING_RESULT_TYPES = {
    "Slice": "Slice",
    "const Slice": "Slice",
    "const std::string &": "const std::string&",
    "std::string": "std::string",
    "const std::string": "std::string",
}


class GenError(Exception):
    pass


def norm_type(t: str) -> str:
    t = t.replace("ROCKSDB_NAMESPACE::", "").replace("rocksdb::", "")
    return " ".join(t.split())


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


@dataclass
class Binding:
    handle: "Handle"
    entry: dict

    @property
    def name(self) -> str:
        return self.entry["name"]


@dataclass
class Handle:
    c_type: str
    rep: str
    struct: str
    var: str
    create: str | None
    destroy: dict | None
    bindings: list[Binding] = field(default_factory=list)

    def rep_kind(self) -> tuple[str, str]:
        """Return (kind, C++ class) of rep: value, pointer, shared or unique."""
        rep = norm_type(self.rep)
        m = re.fullmatch(r"std::(shared|unique)_ptr<\s*(?:const\s+)?([\w:]+)\s*>", rep)
        if m:
            return m.group(1), m.group(2)
        m = re.fullmatch(r"(?:const\s+)?([\w:]+)\s*\*", rep)
        if m:
            return "pointer", m.group(1)
        return "value", rep.removeprefix("const ")

    def rep_is_const(self) -> bool:
        rep = norm_type(self.rep)
        return bool(re.match(r"(std::(shared|unique)_ptr<\s*)?const\b", rep))


def load_handles(path: Path) -> tuple[list[str], list[Handle]]:
    data = json.loads(path.read_text())
    if data.get("schema_version") != SCHEMA_VERSION:
        raise GenError(f"{path}: unsupported schema_version")
    unknown = set(data) - {"schema_version", "description", "headers", "handles"}
    if unknown:
        raise GenError(f"{path}: unknown top-level keys {sorted(unknown)}")
    handles: list[Handle] = []
    seen_types: set[str] = set()
    seen_names: set[str] = set()

    def claim(name: str) -> None:
        if not re.fullmatch(r"rocksdb_\w+", name):
            raise GenError(f"invalid C function name {name!r}")
        if name in seen_names:
            raise GenError(f"duplicate C function {name} in {path.name}")
        seen_names.add(name)

    for raw in data["handles"]:
        unknown = set(raw) - HANDLE_KEYS
        if unknown:
            raise GenError(f"{raw.get('c_type')}: unknown keys {sorted(unknown)}")
        c_type = raw["c_type"]
        if c_type in seen_types:
            raise GenError(f"duplicate handle {c_type}")
        seen_types.add(c_type)
        if raw.get("struct") not in ("generated", "manual"):
            raise GenError(f"{c_type}: struct must be 'generated' or 'manual'")
        destroy = raw.get("destroy")
        if destroy is not None:
            if (
                set(destroy) - {"name", "owns_rep", "receiver_const"}
                or not isinstance(destroy.get("owns_rep"), bool)
                or not isinstance(destroy.get("receiver_const", False), bool)
            ):
                raise GenError(
                    f"{c_type}: destroy takes name, owns_rep and optional receiver_const"
                )
            claim(destroy["name"])
        if raw.get("create") is not None:
            claim(raw["create"])
        handle = Handle(
            c_type=c_type,
            rep=raw["rep"],
            struct=raw["struct"],
            var=raw["var"],
            create=raw.get("create"),
            destroy=destroy,
        )
        handle.rep_kind()  # validate
        if (
            destroy is not None
            and destroy["owns_rep"]
            and handle.rep_kind()[0] != "pointer"
        ):
            raise GenError(f"{c_type}: owns_rep only applies to a raw pointer rep")
        for entry in raw.get("methods", []):
            unknown = set(entry) - METHOD_KEYS
            if unknown:
                raise GenError(f"{entry.get('name')}: unknown keys {sorted(unknown)}")
            claim(entry["name"])
            if "reason" in entry and (
                not isinstance(entry["reason"], str)
                or not entry["reason"].strip()
                or not ({"receiver_const", "c_types"} & set(entry))
            ):
                raise GenError(
                    f"{entry['name']}: reason must be a non-empty string "
                    "explaining a receiver_const or c_types pin"
                )
            handle.bindings.append(Binding(handle, entry))
        handles.append(handle)
    return data.get("headers", []), handles


# ---------------------------------------------------------------------------
# C++ declarations (clang JSON AST)
# ---------------------------------------------------------------------------


@dataclass
class Param:
    name: str
    type: str  # normalized qualType as written
    has_default: bool


@dataclass
class Function:
    owner: str  # declaring class
    name: str
    params: list[Param]
    result: str
    is_const: bool


class CxxIndex:
    """Looks up C++ declarations in a translation unit of public headers."""

    def __init__(self, clang: str, headers: list[str]):
        self.clang = clang
        self._tu = tempfile.NamedTemporaryFile(
            "w", suffix=".cc", prefix="c_api_gen_handles_", delete=False
        )
        for header in headers:
            self._tu.write(f'#include "{header}"\n')
        self._tu.close()
        self._dumps: dict[str, list[dict]] = {}

    def close(self) -> None:
        Path(self._tu.name).unlink(missing_ok=True)

    def prefetch(self, names: Iterable[str]) -> None:
        todo = sorted({n for n in names if n not in self._dumps})
        with ThreadPoolExecutor() as pool:
            for name, nodes in zip(todo, pool.map(self._dump, todo)):
                self._dumps[name] = nodes

    def _dump(self, name: str) -> list[dict]:
        """The declarations whose qualified name contains rocksdb::`name`."""
        cmd = [
            self.clang,
            "-std=c++20",
            "-x",
            "c++",
            f"-I{ROOT / 'include'}",
            f"-I{ROOT}",
            "-Xclang",
            "-ast-dump=json",
            "-Xclang",
            # The filter is a substring match on the qualified name, so the
            # namespace prefix keeps nested namesakes (MemTableRep::Iterator)
            # out of a lookup of a namespace-scope class (Iterator).
            f"-ast-dump-filter=rocksdb::{name}",
            "-fsyntax-only",
            self._tu.name,
        ]
        proc = subprocess.run(cmd, check=True, text=True, capture_output=True)
        return list(iter_json_docs(proc.stdout))

    def nodes(self, name: str) -> list[dict]:
        if name not in self._dumps:
            self._dumps[name] = self._dump(name)
        return self._dumps[name]

    def _find(self, qualified: str, kinds: tuple[str, ...]) -> dict | None:
        # Each declaration matching the dump filter is a separate document.
        last = qualified.split("::")[-1]
        for node in self.nodes(qualified):
            if node.get("kind") not in kinds or node.get("name") != last:
                continue
            if node.get("kind") == "CXXRecordDecl" and not node.get(
                "completeDefinition"
            ):
                continue
            return node
        return None

    def record(self, name: str) -> dict:
        node = self._find(name, ("CXXRecordDecl",))
        if node is None:
            raise GenError(f"C++ class {name} not found in the parsed headers")
        return node

    def is_enum(self, name: str) -> bool:
        return self._find(name, ("EnumDecl",)) is not None

    def typedef_target(self, name: str) -> str | None:
        node = self._find(name, ("TypedefDecl", "TypeAliasDecl"))
        return None if node is None else norm_type(node["type"]["qualType"])

    def methods(self, cls: str, name: str) -> list[Function]:
        """Public overloads of `name` that a call through `cls` can resolve to.

        Follows C++ member name lookup for the shapes the bindings use, then
        keeps the overloads that are public in `cls`:

        - a declaration of `name` in a class, of any access, hides every
          base-class overload
        - `using Base::name;` brings back Base's overloads only, with the
          access of the using-declaration, so a public one also exposes
          Base's protected overloads
        - otherwise the lookup continues in the bases, whatever their access

        Raises GenError where the generator does not model the lookup: `name`
        found through more than one base (even one virtual base reached twice),
        or a ref-qualified overload. Function templates hide like any other
        declaration but are never returned.
        """
        _, found = self._lookup(cls, name)
        # A derived declaration and a using-declared base overload with the
        # same parameters and constness are one overload: the first, most
        # derived one, whose default arguments a call uses.
        visible: list[Function] = []
        for f, public in found:
            if public and all(_signature(g) != _signature(f) for g in visible):
                visible.append(f)
        if any(not p.name for f in visible for p in f.params):
            # An override often leaves parameters unnamed; name them after the
            # declaration it overrides, even where name lookup hides that one.
            every = self._declarations(cls, name)
            for f in visible:
                fill_param_names(f, every)
        return visible

    def _members(self, cls: str, name: str) -> Iterable[tuple[dict, str]]:
        """Declarations named `name` in `cls` itself, with their access."""
        node = self.record(cls)
        access = "private" if node.get("tagUsed") == "class" else "public"
        for child in node.get("inner", []) or []:
            kind = child.get("kind")
            if kind == "AccessSpecDecl":
                access = child.get("access", access)
            elif child.get("isImplicit"):
                continue
            elif kind == "UsingDecl":
                if child.get("name", "").split("::")[-1] == name:
                    yield child, access
            elif (
                kind in ("CXXMethodDecl", "FunctionTemplateDecl")
                and child.get("name") == name
            ):
                yield child, access

    def _lookup(self, cls: str, name: str) -> tuple[bool, list[tuple[Function, bool]]]:
        """Member name lookup of `name` in `cls`.

        Returns whether any declaration was found (a function template counts,
        since it hides base overloads too) and each overload found with
        whether it is a public member of `cls`.
        """
        own: list[tuple[Function, bool]] = []
        via_using: list[tuple[Function, bool]] = []
        declared = False
        for child, access in self._members(cls, name):
            declared = True
            public = access == "public"
            if child["kind"] == "CXXMethodDecl":
                own.append((_function(cls, child), public))
            elif child["kind"] == "UsingDecl":
                # Every overload it names takes the using-declaration's access.
                base = _base_name(child["name"].rsplit("::", 1)[0])
                via_using += [(f, public) for f, _ in self._lookup(base, name)[1]]
        if declared:
            # A derived declaration comes first so that it wins over a
            # using-declared base overload with the same parameters.
            return True, own + via_using
        found_in: list[str] = []
        found: list[tuple[Function, bool]] = []
        for base in self.record(cls).get("bases", []):
            base_name = _base_name(base["type"]["qualType"])
            base_declared, base_found = self._lookup(base_name, name)
            if base_declared:
                found_in.append(base_name)
                # Protected or private inheritance makes every member of the
                # base non-public in cls.
                public_base = base.get("access") == "public"
                found += [(f, public and public_base) for f, public in base_found]
        if len(found_in) > 1:
            raise GenError(
                f"{name} is ambiguous in {cls}: found in bases {', '.join(found_in)}"
            )
        return bool(found_in), found

    def _declarations(self, cls: str, name: str) -> list[Function]:
        """Every method named `name` in `cls` and its bases, hidden or not."""
        out = [
            _function(cls, child)
            for child, _ in self._members(cls, name)
            if child["kind"] == "CXXMethodDecl"
        ]
        for base in self.record(cls).get("bases", []):
            out += self._declarations(_base_name(base["type"]["qualType"]), name)
        return out


def _base_name(spelled: str) -> str:
    return norm_type(spelled).split("<")[0]


def fill_param_names(target: Function, donors: list[Function]) -> None:
    """Name `target`'s unnamed parameters after a donor with the same types."""
    types = [p.type for p in target.params]
    for donor in donors:
        if [p.type for p in donor.params] == types:
            target.params = [
                p if p.name else Param(q.name, p.type, p.has_default)
                for p, q in zip(target.params, donor.params)
            ]


def _function(owner: str, node: dict) -> Function:
    qual = node["type"]["qualType"]
    if "&" in qual[qual.rindex(")") + 1 :]:
        # Which of f() & and f() && a call picks depends on the value category
        # of the object, which the generator does not model.
        raise GenError(f"{owner}::{node['name']} is ref-qualified; not supported")
    params = [
        Param(p.get("name", ""), norm_type(p["type"]["qualType"]), "init" in p)
        for p in node.get("inner", []) or []
        if p.get("kind") == "ParmVarDecl"
    ]
    result = norm_type(qual[: qual.index("(")])
    is_const = bool(re.search(r"\)\s*const\b", qual))
    return Function(owner, node["name"], params, result, is_const)


# ---------------------------------------------------------------------------
# Type mapping
# ---------------------------------------------------------------------------


@dataclass
class CParam:
    c_type: str
    name: str


@dataclass
class Mapped:
    c_params: list[CParam]
    arg: str


class TypeMapper:
    def __init__(self, index: CxxIndex, handles: list[Handle]):
        self.index = index
        self.handles = {h.c_type: h for h in handles}
        self.by_class: dict[str, list[Handle]] = {}
        for h in handles:
            self.by_class.setdefault(h.rep_kind()[1], []).append(h)

    def scalar(self, cxx: str, context: str, scope: str = "") -> tuple[str, str | None]:
        """Map an arithmetic/enum type. Returns (C type, enum C++ type or None).

        `scope` is the class that declares the function: a type written inside
        it (`IndexMode`) may name one of its members (`Owner::IndexMode`).
        """
        seen = set()
        t = cxx
        while True:
            if t in C_SCALARS:
                return t, None
            if t == "bool":
                return "unsigned char", None
            names = [f"{scope}::{t}", t] if scope and "::" not in t else [t]
            enum = next((n for n in names if self.index.is_enum(n)), None)
            if enum is not None:
                return "int", enum
            if t in seen:
                break
            seen.add(t)
            target = next(
                (r for r in map(self.index.typedef_target, names) if r is not None),
                None,
            )
            if target is None:
                break
            t = target
        raise GenError(f"{context}: no C mapping for C++ type {cxx!r}")

    def resolve_result(self, fn: Function) -> str:
        """The result type, with a typedef of Status or a string resolved."""
        known = STATUS_TYPES | STRING_RESULT_TYPES.keys() | {"void"}
        # Each new typedef lookup runs clang over all the headers. Scalars
        # already have a C mapping and an explicit pointer is not an alias.
        if (
            fn.result in known
            or fn.result in C_SCALARS
            or fn.result == "bool"
            or fn.result.endswith("*")
        ):
            return fn.result
        const = "const " if fn.result.startswith("const ") else ""
        bare = fn.result.removeprefix("const ")
        for name in (f"{fn.owner}::{bare}", bare):
            target = self.index.typedef_target(name)
            if target is not None and f"{const}{target}" in known:
                return f"{const}{target}"
        return fn.result

    def handle_for(self, cls: str, context: str, preferred: str | None) -> Handle:
        if preferred is not None:
            handle = self.handles.get(preferred)
            if handle is None or handle.rep_kind()[1] != cls:
                raise GenError(
                    f"{context}: param_handles names {preferred}, which does not wrap {cls}"
                )
            return handle
        candidates = self.by_class.get(cls, [])
        if len(candidates) != 1:
            raise GenError(
                f"{context}: {len(candidates)} handles wrap {cls}; "
                "name one in param_handles"
            )
        return candidates[0]

    def param(
        self, p: Param, context: str, preferred: str | None, scope: str = ""
    ) -> Mapped:
        t = p.type
        n = p.name
        if not n:
            raise GenError(f"{context}: unnamed C++ parameter")
        if t in SLICE_TYPES:
            return Mapped(
                [CParam("const char*", n), CParam("size_t", f"{n}_len")],
                f"Slice({n}, {n}_len)",
            )
        if t in STRING_PARAM_TYPES:
            return Mapped([CParam("const char*", n)], f"std::string({n})")
        m = re.fullmatch(r"(const )?([\w:]+) (\*|&)", t)
        sp = re.fullmatch(
            r"(?:const )?std::(shared_ptr|unique_ptr)<(?:const )?([\w:]+)> ?&?", t
        )
        if m or sp:
            cls = (sp or m).group(2)
            if cls in self.by_class or preferred is not None:
                return self._handle_param(t, cls, n, m, sp, context, preferred)
        c_type, enum = self.scalar(t.removeprefix("const "), context, scope)
        arg = f"static_cast<{enum}>({n})" if enum else n
        return Mapped([CParam(c_type, n)], arg)

    def _handle_param(self, t, cls, n, m, sp, context, preferred) -> Mapped:
        handle = self.handle_for(cls, context, preferred)
        kind, _ = handle.rep_kind()
        is_const = bool(m and m.group(1))
        if sp:
            if kind != sp.group(1).split("_")[0]:
                raise GenError(
                    f"{context}: {t} needs a {sp.group(1)} rep, {handle.c_type} has {kind}"
                )
            return Mapped([CParam(f"{handle.c_type}*", n)], f"{n}->rep")
        ref = m.group(3)
        c_type = f"{'const ' if is_const else ''}{handle.c_type}*"
        if kind == "value":
            arg = f"{n}->rep" if ref == "&" else f"&{n}->rep"
        elif kind == "pointer":
            arg = f"*{n}->rep" if ref == "&" else f"{n}->rep"
        else:  # shared / unique
            arg = f"*{n}->rep" if ref == "&" else f"{n}->rep.get()"
        return Mapped([CParam(c_type, n)], arg)


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------


@dataclass
class Rendered:
    name: str
    decl: list[str]
    impl: list[str]


def _doc_lines(entry: dict) -> list[str]:
    doc = entry.get("doc")
    if doc is None:
        return []
    if isinstance(doc, str):
        doc = [doc]
    return list(doc)


def _signature(f: Function) -> str:
    return str([p.type for p in f.params]) + (" const" if f.is_const else "")


def _select(
    name: str,
    candidates: list[Function],
    entry: dict,
    label: str,
    object_const: bool | None,
) -> Function:
    """Pick the overload the generated call resolves to.

    `candidates` are the distinct overloads CxxIndex.methods() returns.
    `object_const` is whether the C++ object the call goes through is const,
    or None when that is still open: a by-value rep whose handle parameter
    takes its constness from the method unless `receiver_const` says.
    """
    if not candidates:
        raise GenError(f"{name}: no public C++ {label}")
    overload = entry.get("overload")
    if overload is not None:
        wanted = [norm_type(t) for t in overload]
        matches = [f for f in candidates if [p.type for p in f.params] == wanted]
        if not matches:
            raise GenError(
                f"{name}: overload {wanted} matches none of: "
                + "; ".join(_signature(f) for f in candidates)
            )
    else:
        matches = candidates
    if len(matches) == 2 and [p.type for p in matches[0].params] == [
        p.type for p in matches[1].params
    ]:
        # f(...) and f(...) const: the call picks by the object's constness.
        if object_const is None:
            raise GenError(
                f"{name}: {label} has const and non-const overloads; "
                "pick one with `receiver_const`"
            )
        matches = [f for f in matches if f.is_const == object_const]
    if len(matches) != 1:
        raise GenError(
            f"{name}: {label} is overloaded; pick one with `overload`: "
            + "; ".join(_signature(f) for f in matches)
        )
    if object_const and not matches[0].is_const:
        raise GenError(
            f"{name}: the call goes through a const object; {label} is not const"
        )
    return matches[0]


def _object_const(handle: Handle, entry: dict) -> bool | None:
    """Whether the C++ object a call goes through is const (None: not yet known).

    A const handle parameter makes the object const only for a by-value rep;
    through a pointer, the pointee type decides.
    """
    if handle.rep_is_const():
        return True
    if handle.rep_kind()[0] == "value":
        return entry.get("receiver_const")
    return False


def _render_params(
    name: str, entry: dict, fn: Function, mapper: TypeMapper, c_types: dict
) -> tuple[list[CParam], list[str]]:
    """C parameters and C++ arguments for the call, after the handle.

    Consumes the parameter pins in `c_types`.
    """
    # Entry keys name a C++ parameter by its name, or by its zero-based
    # position when the declaration leaves it unnamed.
    param_names = dict(entry.get("param_names", {}))
    params = [Param(p.name or str(i), p.type, p.has_default) for i, p in enumerate(fn.params)]
    renames = {p.name: param_names.pop(p.name) for p in params if p.name in param_names}
    if param_names:
        raise GenError(
            f"{name}: param_names names unknown parameters {sorted(param_names)}"
        )
    bind = dict(entry.get("bind", {}))
    arity = entry.get("arity", len(params))
    if not 0 <= arity <= len(params):
        raise GenError(f"{name}: arity {arity} out of range")
    for p in params[arity:]:
        if not p.has_default:
            raise GenError(
                f"{name}: C++ parameter {p.name} has no default; raise arity"
            )
        if p.name in bind:
            raise GenError(f"{name}: bound parameter {p.name} is past arity {arity}")
    param_handles = entry.get("param_handles", {})

    c_params: list[CParam] = []
    args: list[str] = []
    for p in params[:arity]:
        if p.name in bind:
            args.append(bind.pop(p.name))
            continue
        c_name = renames.get(p.name, p.name)
        if not re.fullmatch(r"[A-Za-z_]\w*", c_name):
            raise GenError(
                f"{name}: C++ parameter {p.name} is unnamed; name it in param_names"
            )
        mapped = mapper.param(
            Param(c_name, p.type, p.has_default),
            f"{name}({p.name})",
            param_handles.get(p.name),
            fn.owner,
        )
        if p.name in c_types:
            if len(mapped.c_params) != 1:
                raise GenError(
                    f"{name}: c_types cannot pin multi-value parameter {p.name}"
                )
            pinned = c_types.pop(p.name)
            mapped.c_params[0].c_type = pinned
            cxx_type = p.type.removeprefix("const ")
            if mapped.arg == c_name and pinned != cxx_type:
                mapped.arg = f"static_cast<{cxx_type}>({c_name})"
        c_params.extend(mapped.c_params)
        args.append(mapped.arg)
    if bind:
        raise GenError(f"{name}: bind names unknown parameters {sorted(bind)}")
    return c_params, args


def _render_result(
    name: str,
    entry: dict,
    fn: Function,
    call: str,
    mapper: TypeMapper,
    pinned: str | None,
) -> tuple[str, list[CParam], list[str]]:
    """C return type, trailing C parameters (errptr, len) and body for `call`.

    `pinned` is the `c_types` pin of the return type, if any.
    """
    result_policy = entry.get("result")
    result = mapper.resolve_result(fn)
    if pinned is not None and (
        result_policy is not None
        or result in STATUS_TYPES | STRING_RESULT_TYPES.keys() | {"void"}
    ):
        raise GenError(f"{name}: c_types cannot pin the return of {fn.result!r}")
    if result_policy == "discard" or result == "void":
        if result_policy == "discard" and result == "void":
            raise GenError(f"{name}: result: discard on a void C++ function")
        return "void", [], [f"{call};"]
    if result in STATUS_TYPES:
        return "void", [CParam("char**", "errptr")], [f"SaveError(errptr, {call});"]
    if result in STRING_RESULT_TYPES:
        if result_policy not in ("borrow", "slice", "copy"):
            raise GenError(
                f"{name}: string result {fn.result!r} needs `result: borrow`, "
                "`result: slice` or `result: copy`"
            )
        local_type = STRING_RESULT_TYPES[result]
        if result_policy != "copy" and local_type == "std::string":
            raise GenError(f"{name}: cannot borrow a std::string returned by value")
        body = [f"{local_type} s = {call};"]
        if result_policy == "slice":
            body += [
                "rocksdb_slice_t result;",
                "result.data = s.data();",
                "result.size = s.size();",
                "return result;",
            ]
            return "rocksdb_slice_t", [], body
        body.append("*len = s.size();")
        if result_policy == "borrow":
            return "const char*", [CParam("size_t*", "len")], body + ["return s.data();"]
        return "char*", [CParam("size_t*", "len")], body + ["return CopyString(s);"]
    if result_policy is not None:
        raise GenError(
            f"{name}: result policy {result_policy!r} does not apply to {fn.result!r}"
        )
    c_ret, enum = mapper.scalar(fn.result, f"{name}(result)", fn.owner)
    if pinned is not None and pinned != fn.result:
        return pinned, [], [f"return static_cast<{pinned}>({call});"]
    if pinned is not None:
        return pinned, [], [f"return {call};"]
    if enum is not None:
        # Widening an enum to its C integer is checked at compile time.
        return c_ret, [], [f"return ROCKSDB_NAMESPACE::lossless_cast<{c_ret}>({call});"]
    return c_ret, [], [f"return {call};"]


def render_binding(binding: Binding, index: CxxIndex, mapper: TypeMapper) -> Rendered:
    """The C declaration and definition of one method binding."""
    entry = binding.entry
    name = entry["name"]
    handle = binding.handle
    kind, cls = handle.rep_kind()
    fn = _select(
        name,
        index.methods(cls, entry["method"]),
        entry,
        f"method {cls}::{entry['method']}",
        _object_const(handle, entry),
    )
    c_types = dict(entry.get("c_types", {}))
    receiver_const = entry.get("receiver_const", fn.is_const)
    c_params = [
        CParam(f"{'const ' if receiver_const else ''}{handle.c_type}*", handle.var)
    ]
    params, args = _render_params(name, entry, fn, mapper, c_types)
    c_params += params
    access = "." if kind == "value" else "->"
    call = f"{handle.var}->rep{access}{fn.name}({', '.join(args)})"
    ret, trailing, body = _render_result(
        name, entry, fn, call, mapper, c_types.pop("return", None)
    )
    c_params += trailing
    if c_types:
        raise GenError(f"{name}: c_types names unknown parameters {sorted(c_types)}")

    param_texts = [f"{p.c_type} {p.name}" for p in c_params]
    decl = _doc_lines(entry) + format_signature(
        f"extern ROCKSDB_LIBRARY_API {ret} {name}(", param_texts, ");"
    )
    impl = format_signature(f"{ret} {name}(", param_texts, ") {")
    impl += [f"  {line}" for line in body] + ["}"]
    return Rendered(name, decl, impl)


def render_lifecycle(handle: Handle) -> list[Rendered]:
    out = []
    if handle.create:
        decl = format_signature(
            f"extern ROCKSDB_LIBRARY_API {handle.c_type}* {handle.create}(",
            ["void"],
            ");",
        )
        impl = [
            f"{handle.c_type}* {handle.create}() {{",
            f"  return new {handle.c_type};",
            "}",
        ]
        out.append(Rendered(handle.create, decl, impl))
    if handle.destroy:
        name = handle.destroy["name"]
        const = "const " if handle.destroy.get("receiver_const", False) else ""
        param = f"{const}{handle.c_type}* {handle.var}"
        decl = format_signature(
            f"extern ROCKSDB_LIBRARY_API void {name}(", [param], ");"
        )
        body = []
        if handle.destroy["owns_rep"]:
            body.append(f"  delete {handle.var}->rep;")
        body.append(f"  delete {handle.var};")
        impl = format_signature(f"void {name}(", [param], ") {") + body + ["}"]
        out.append(Rendered(name, decl, impl))
    return out


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

INCLUDE_RE = re.compile(r'^#include "(c_api_gen/[^"]+\.inc)"$', re.MULTILINE)


def existing_names() -> set[str]:
    """C functions declared or defined outside this generator's own outputs."""
    names: set[str] = set()
    for base in ("c_base.h", "c_base.cc"):
        texts = [(TEMPLATE_ROOT / base).read_text()]
        for rel in INCLUDE_RE.findall(texts[0]):
            path = ROOT / rel
            if Path(rel).name not in OWN_OUTPUTS and path.exists():
                texts.append(path.read_text())
        for text in texts:
            names |= set(extract_function_decls(text)) | set(
                extract_function_defs(text)
            )
    return names


def function_names(path: Path) -> set[str]:
    """The C functions generated for the handles in `path`."""
    _, handles = load_handles(path)
    names: set[str] = set()
    for handle in handles:
        if handle.create:
            names.add(handle.create)
        if handle.destroy:
            names.add(handle.destroy["name"])
        names.update(binding.name for binding in handle.bindings)
    return names


BANNER = [
    "//  Copyright (c) Meta Platforms, Inc. and affiliates.",
    "//  This source code is licensed under both the GPLv2 (found in the",
    "//  COPYING file in the root directory) and Apache 2.0 License",
    "//  (found in the LICENSE.Apache file in the root directory).",
    # "\x40" is "@" -- escaped so this generator source is not flagged as generated
    "// \x40generated",
    "// -----------------------------------------------------------------------------",
    "// Auto-generated by tools/c_api_gen/handle_bindings.py.",
    "// DO NOT EDIT THIS FILE DIRECTLY.",
    "// Source: tools/c_api_gen/handles.json",
    "// -----------------------------------------------------------------------------",
    "",
]


def generate(clang: str, path: Path = HANDLES_PATH) -> dict[Path, str]:
    headers, handles = load_handles(path)
    taken = existing_names()
    index = CxxIndex(clang, headers)
    try:
        index.prefetch([h.rep_kind()[1] for h in handles if h.bindings])
        mapper = TypeMapper(index, handles)
        structs = list(BANNER)
        header = list(BANNER)
        source = list(BANNER)
        errors: list[str] = []
        for handle in handles:
            if handle.struct == "generated":
                structs += [
                    f"struct {handle.c_type} {{",
                    f"  {handle.rep} rep;",
                    "};",
                    "",
                ]
            rendered: list[Rendered] = render_lifecycle(handle)
            for binding in handle.bindings:
                try:
                    rendered.append(render_binding(binding, index, mapper))
                except GenError as exc:
                    errors.append(str(exc))
            if not rendered:
                continue
            header += [f"/* {handle.c_type} */", ""]
            source += [f"/* {handle.c_type} */", ""]
            for r in rendered:
                if r.name in taken:
                    errors.append(
                        f"{r.name} is generated from {path.name} but also hand-written "
                        "or generated elsewhere; delete the other copy"
                    )
                header += r.decl + [""]
                source += r.impl + [""]
        if errors:
            raise GenError("\n".join(errors))
    finally:
        index.close()
    return {
        STRUCTS_OUT: "\n".join(structs).rstrip() + "\n",
        HEADER_OUT: "\n".join(header).rstrip() + "\n",
        SOURCE_OUT: "\n".join(source).rstrip() + "\n",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--clang", default="clang++", help="clang++ used to parse C++ headers"
    )
    parser.add_argument("--handles", type=Path, default=HANDLES_PATH)
    args = parser.parse_args()
    try:
        outputs = generate(args.clang, args.handles)
    except GenError as exc:
        for line in str(exc).splitlines():
            print(f"error: {line}", file=sys.stderr)
        return 1
    for out_path, content in outputs.items():
        write_if_changed(out_path, content)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
