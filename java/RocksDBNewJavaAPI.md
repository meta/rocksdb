# Thoughts on the New RocksDB Java (FFM) API

## Resources

- [Adam's Presentation](https://evolvedbinary.slides.com/adamretter/rocksjava-present-and-future)
- [Adam's Presentation](https://evolvedbinary.slides.com/adamretter/rocksjava-past-present-and-future#18)
- [JNI Spec](https://docs.oracle.com/en/java/javase/17/docs/specs/jni/functions.html)
- [Prototype Blog Post](https://rocksdb.org/blog/2024/02/20/foreign-function-interface.html)
- [Prototype PR](https://github.com/facebook/rocksdb/pull/11095)
- [FFM API](https://docs.oracle.com/en/java/javase/25/core/foreign-function-and-memory-api.html)
- [FFM JEP 454](https://openjdk.org/jeps/454)
- [New Prototype jextract PR](https://github.com/facebook/rocksdb/pull/15369)

## Ground Rules

- We don't want a big bang change. That is to say, we will keep supporting Java 8, and the associated JNI-based
API, for the foreseeable future. In parallel, we will introduce an FFM-based API. This API will initially support
only core functions, and will be considered experimental; it will be grown incrementally so that at a point,
we will be able to deprecate and remove the JNI API.
- It seems clear to me that this is what @adamretter describes as the *Parallel* approach , in his [Future Presentation](https://evolvedbinary.slides.com/adamretter/rocksjava-present-and-future).

## Observations

- FFM has performance advantages. It is generally (a little, sometimes a lot) more efficient at crossing the native boundary than JNI. This is in terms of cost per Native method invocation.

## Earlier Prototype

See [Prototype Blog Post](https://rocksdb.org/blog/2024/02/20/foreign-function-interface.html).

Implemented with the preview at Java 19, theory was to use the RocksDB `PinnableSlice`
concept to return a reference to a result buffer without adding copy operations,
when performing a `get()` operation.
This resulted in comparable performance to the existing JNI-based implementation, when the copy-out
was measured.

## Existing `C` API

The existing ``C` API is now partially auto-generated from configuration, by a script. Base methods are provided
as source for the script, and together with some configuration.
This seems to be an eminently pragmatic way of building the API.

## jextract

Having installed or built a recent version of `jextract`
```bash
$ cd $ROCKSDB_REPO_DIR
$ jextract --include-dir ./include/rocksdb --output ./java/src/main/java --target-package org.rocksdb.generated --library rocksdb ./include/rocksdb/c.h
```
we have modified the RocksDB `./Makefile` and `./java/Makefile` to run `jextract` on the (already-generated) `C`-API,
generating a Java API, adding the generated code to the current (JNI) library. There is a top-level `jffm_sample` goal
which does all the work to build and run this.
```
EXTRA_CXXFLAGS="-Wno-error -Wno-nonnull" make -j12 jffm_sample
```
## Critical APIs

Some [JDK 24 Performance Improvements](https://inside.java/2025/03/19/performance-improvements-in-jdk24/) were
introduced in JDK 24.

We can use [`Linker.Option.critical`](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/lang/foreign/Linker.Option.html#critical(boolean)) to flag a MethodHandle as *critical*, and promise to the
JVM that the called method will obey extra rules which allow it to apply special optimizations. This option may also take a `boolean allowHeapAccess` which allows the use of on-heap `MemorySegment`s as parameters to the called methods; by wrapping a Java `byte[]` in a `MemorySegment` it can be passed to native without first being copied to native memory.

## Performance Critical Java API Methods

We would like to ensure that a set of core, or a set of usable, methods can be provided that exploit the benefits
of FFM as well as possible, allowing clients to extract maximum performance from an FFM-based Java API.

See for example `rocksdb_batched_multi_get_pinned_cf()` in `c_base.cc`

We would like to be able to fetch the results of this method efficiently into Java.
Using `Linker.Option.critical` here opens up some possibilities as 

## Wrapping the generated API

Even with the API *generated* by `jextract`, we have to write quite a lot of boilerplate to turn the notionally
Java method call
```
MemorySegment value =
        rocksdb_c_api_2.rocksdb_get(db, read_options, keySegment, keySize, vallenSegment, errptr);
```
into something that is still quite verbose. Our first attempt at calling RocksDB via FFM,
specifically the basic *get* method `rocksdb_c_api_2.rocksdb_get()` has us writing this:
```java
  /**
   * Fetch the value for a supplied key
   * @param key to look up
   * @return a {@link java.lang.foreign.MemorySegment} containing the retrieved value, or {@code null} if no value exists for the key
   * @throws RocksDBException if an error occurs
   */
  public MemorySegment get(String key) throws RocksDBException {
    MemorySegment read_options = rocksdb_c_api.rocksdb_readoptions_create();
    MemorySegment keySegment = dbArena.allocateFrom(key, UTF_8);
    long keySize = keySegment.byteSize() - 1; // 0-terminated
    MemorySegment vallenSegment = dbArena.allocateFrom(ValueLayout.JAVA_LONG, 0L);
    MemorySegment errptr = dbArena.allocateFrom(ValueLayout.ADDRESS, NULL);
    MemorySegment value =
        rocksdb_c_api_2.rocksdb_get(db, read_options, keySegment, keySize, vallenSegment, errptr);
    MemorySegment err = errptr.get(ValueLayout.ADDRESS, 0L);
    if (err.address() == NULL.address()) {
      // success
      if (value.address() == NULL.address()) {
        // Status is NOT_FOUND
        return null;
      }
      long vallen = vallenSegment.get(ValueLayout.JAVA_LONG, 0);
      return value.asSlice(0L, vallen);
    } else {
      err = err.reinterpret(Long.MAX_VALUE);
      String message = err.getString(0, UTF_8);
      throw new RocksDBException("rocksdb_get() " + message);
    }
  }
```
We need to simplify that, and to address the fact that _everything_ is currently a `MemorySegment`.

Analogously to the existing `RocksObject` class in Java, we propose a `RocksFFMObject` which
usually (almost always ?) will wrap a `MemorySegment`, just as `RocksObject` wraps a 
`long _nativeHandle`. It also seems natural to give this the same
lifecycle-management as `RocksObject`.

So then we would have:
```java
class ReadOptions extends RocksFFMObject {
  // methods wrapping the generated `read_options_t` API
}
```
and we call
```java
public MemorySegment get(ReadOptions readOptions, String key)
```

## MultiGet

See `rocksdb_batched_multi_get_pinned_cf()` in `c_base.cc`.
- We want to look at how to offer this method (really a set of methods) efficiently.
- This is a test case because `multiGet()` methods were created for the sake of efficiency.

## Write Batch

The cost of the JNI native transition was always a major problem for efficient use of the `WriteBatch` API.
The combination of critical `MethodHandle`s and heap-based `MemorySegment`s may offer enough of a performance
win to make the difference when accessing the `WriteBatch` API. The idea is that adding a Java heap-based
value to the write batch becomes almost as cheap as adding a `malloc()`-ed memory buffer in `C`; certainly
for values of more than 2 or 3 bytes in size. This is based on the assumption that buffers are copied exactly
once, into a native/C++ write batch buffer, in both the Java and the `malloc()` case.

## Arenas and efficient boilerplate code

We need to think about how `Arena`s work for efficient allocation of short-lived and small `MemorySegment`s,
such as error pointers.
We might want some sliced `Arena`s for that. We also need to consider the scope of `Arena`s.
- Sometimes a `MemorySegment` can naturally come from a confined `Arena`, because its usage is restricted to the
lifetime of a single call.
- Sometimes an `Arena` should be provided to the API to allocate from,
because the caller best knows the scope of 

## API Variants

The existing Java API provides a broad range of methods, with permutations of the API
for each of the underlying RocksDB operations:
* different encapsulations of data (`byte[]`, `ByteBuffer`)
* Column family specified or not
* Options specified or not
* Transactional API vs standard API vs ...

We believe that the variants will be requested by users. There are 2 ways to go about this.
1. Implement all the method variants in the same way, with every native method wrapped by a Java `MethodHandle`
which ultimately exposes a method to the user-level Java API.
2. Implement the broadest method variant (largest number of parameters) wrapping that Java `MethodHandle`,
and then wrap the Java method with variants in pure Java; then some `C` methods do not get exposed as `MethodHandle`s.

The first option is more consistent with an automated API generation process, which we further discuss and argue for
below.

## Automation / Generation

The `C` API is a generated API. The generation is driven from a combination of base code and configuration.
This seems like a very pragmatic way to do it. But, it probably means that not all the `C` API methods pass
through the generation machinery as abstract objects (i.e. some of the work is just copying opaque text).

With the use of `jextract` on top we get to the stage where we have all of the `C` API exposed as low-level
Java methods; the example above shows how much boilerplate we still need to add, in order to turn that into
_natural_ Java.

If we could hook into `jextract` where it generates code, we could potentially access all the methods we want
to expose, in particular those that are passed through by the `C` API generation. This would be the perfect
place to enhance the generated code with our own opinionated Java API boilerplate.

We should also still think about the `C` API code generation, and whether we can hook into or adapt that to generate
Java (FFM) at the same time. The information configured in the `C` API configuration, and the information parsed
by `jextract` are probably complementary.

We can also control what we want
to generate from `jextract`, in the sense that we don't need to expose *everything*.
This is slightly incidental, and more about hygiene, and not creating reams of unused stuff.

## Portability

`jextract` has to map the types declared in `C` APIs to Java types. These are then exposed at the generated
Java API. How is this made portable ? In [JEP 454, Describing C types in Java code](https://openjdk.org/jeps/454#:~:text=Describing%20C%20types%20in%20Java%20code) we see that this is done via `Linker.nativeLinker().canonicalLayouts()`, so for example a `long` in `C` is always represented as a `C_LONG` in Java, but that value
layout is calculated dynamically through the current linker:
```java
public static final ValueLayout.OfLong C_LONG = (ValueLayout.OfLong) Linker.nativeLinker().canonicalLayouts().get("long");
```
Earlier versions of `jextract` generated hard constants for these values, based on the platform on which it was
being run. These were definitively non-portable.

Current, platform independent (JDK24+) jextract-ed code gets to be platform independent by generating code which references at runtime `Linker.nativeLinker().canonicalLayouts()` when defining the sizes/types of C_LONG, C_POINTER etc which are used as the parameter types for the method handles for extracted methods.
The NativeLinker is implemented only for common 64bit platforms (aarch64, x64, not much else).
The NativeLinker is also necessary to actually link and call native methods.

32bit builds of the JDK do not have a native linker (e.g. Liberica 23). You can build a 32bit JDK with a fallback linker (which uses libffm, and which is a confusing name, as it's not "native", but it implements the interface). You do this by explicitly configuring the JDK build (I did this with my JDK22 build and it works). BUT if there is a supported-ish 32bit distribution with the fallback linker, I don't know of it.

Slightly incidentally to this argument, it is perfectly reasonable to generate an API without using jextract, we don't need all the things jextract does, the boilerplate is pretty straightforward, and I think it's a good approach to take because we could drive it from the C API generation, we can make our API higher level (RocksFFM objects), and it lets us be flexible with choosing which methods to make critical or allow heap segments.

Nonetheless, we still need a linker, so to support 32bit we still need a custom 32bit JDK which is stuck at JDK23 forever, because 32bit support is deprecated in 24 and removed in 25. So I very strongly recommend that a new RocksFFM API can be 64bit only. I think it is reasonable to tell the 32bit world that they are dinosaurs, and their only option is the existing JNI API, which may be supported for some time, but never taken forward.

### 32 bit is deprecated - some references
- [No 32-bit JDK maintainer](https://mail.openjdk.org/pipermail/jdk-dev/2024-July/009223.html)
- [JEP - Deprecate 32-bit](https://openjdk.org/jeps/501)
- [Canonical Layouts](https://bugs.openjdk.org/browse/JDK-8312523)
- [Require Linker API](https://github.com/openjdk/panama-foreign/pull/850)
- [State of `jextract`](https://cr.openjdk.org/~mcimadamore/panama/jextract_changes.html)
- [Guide - `jextract`](https://github.com/openjdk/jextract/blob/master/doc/GUIDE.md)
- [Heap Segments via `MemorySegment`](https://bugs.openjdk.org/browse/JDK-8318645)

## Prototype

There is now a [prototype branch](https://github.com/evolvedbinary/rocksdb/tree/ffm-jextract-proto)

### Prototype Design / Status

As at (30/11/2026) 

The prototype API is built from multiple components. These are sewn together in the `Makefile` version of the
RocksDB build. The prototype API wraps the new `C` API to RocksDB. That `C` API is in turn partly hand coded,
and partly automatically generated.

The Java API build does 3 things:
1. It exposes the entire current `C` API directly as Java by processing it with `jextract`. This gives
Java code access to an extensive low-level Java API; objects on the RocksDB side are always represented
as `MemorySegment`s. There are *flat* `static` methods corresponding to each and every `C` API function.
Because these are at a low level, they require a large degree of effort to use directly.

2. A Java API generator is implemented which uses structured output from the `C` API generator to create Java class
equivalents of the _generated_ `C` classes; this presents the different `RocksDB` option classes directly to
Java, together with a complete suite of setters and getters for the option fields.
Because these objects take a common form, we can integrate them into the rest of the API.
There comes a point (soon) where this generator should be modified to use [Java Poet](https://www.baeldung.com/java-poet)
as its back end for emitting code.

3. A hand-coded API is implemented in a somewhat fluent style. This API is where the reading and writing of the
database happens; Initially there are classes and methods to `open()`, `get()`, `put()` and `multiGet()` to and from
a RocksDB database. Where options are passed to the low-level API as `MemorySegment`s, these can be retrieved from
the generated option classes.

We are continuing to develop the prototype, and there are a lot more things which need
to happen.

### `multiGet()`

There have been no major problems in implementing a `multiGet()` operation in the new API, as a wrapper
around the `C` API's `multiGet()`. We anticipate that this gives us all the performance benefits of the native
API, e.g. using `io_uring` for variants of `multiGet()` which share a common column family.

### What even is a Fluent API ?

Here is one definition of [Fluent APIs](https://dzone.com/articles/java-fluent-api).

Both [Auto-Complete](https://poutsma-principles.com/blog/2025/05/15/designing-for-short-completion-menus/)
and [consistency](https://poutsma-principles.com/blog/2025/06/11/making-api-feel-like-home/) are driving factors
for API design.

In the current state of our prototype, we have `put()`, `get()`, `multiGet()` methods on the database,
which yield *operational* objects,  which are used for doing variants of putting, getting...
It is simply a pragmatic observation that having 100s of methods available on a database object is confusing
and overloading to the developer. Breaking things up into a number of broad categories of objects,
which in turn offer variants of their operations, feels more tractable.

### WriteBatch and critical operations.

With the previous API, the performance of the `WriteBatch` API over JNI was poor; a combination of JNI call
cost and copying. The [critical API feature](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/lang/foreign/Linker.Option.html#critical(boolean)) introduced into FFM in Java 24 (with bugs removed in 25) makes it
possible to build an API which
1. Passes Java heap memory directly to C over FFM (no copy)
2. Does the FFM call in very few instructions.
These features are exactly what is needed to add the contents of a Java heap buffer to the native write batch buffer
nearly as efficiently as doing it directly from the `C` API.

It may be possible to use [Spoon](#code-generation-tools) to enhance the code generated by `jextract` to add
critical flags to the handles we wish to make critical.

### Systematization

- Can we automate, or systematize, things like the transactional API versus timestamp API versus the base API ?
- Can we automate or systematize thisgs like the column family API ? For this case, column family access should
probably be the standard case, and we may slightly ease the selection of the default column family.

### API Generation and `jextract`

Could we use our java API generator to generate the low-level parts of the FFM API, and replace the use
of `jextract` ? This would be easy for the autogenerated parts of the `C` API, but less so for the 
handmade parts, which are boilerplate-copied into the API.

Notice also that `jextract` generates *everything* by pulling on the `C` API,
and we should usefully spend some time explicitly controlling whart we need it to generate.
The controls exist in `jextract` to do this.

### API Generation Loose Ends

There are no constructors for `RocksdbFlushwaloptions` and many others; we have not yet
worked out how to hook these classes up. It will not be difficult, it is just something that is left to do.

### Pinned Buffers and Disposal Frames

The `multiGet()` API returns data as `MemorySegment`s which are *pinnable slices* in RocksDB parlance.
We do not yet return these slices, so they leak and stuff up the internal memory tables. We need to add
an API method to wrap the low-level method which does release them. But we have a more general model in mind.
We call it a *Disposal Frame*. Each call to an API object (e.g. a `MultiGetter`) operates with a current 
`DisposalFrame implements AutoCloseable` object. The default would be to have a top-level `DisposalFrame`,
with the option to push new ones at inner nestings, for quicker recycling where that is necessary.

Other methods of the `C` API return `MemorySegment`s which are directly `malloc()`-ed memory; these can fit
into the `DisposalFrame` mechanism with their own cleanup methods. 

Do we need more support on the error path, as a special case ? e.g. disposal of the error message.

### `Arena`s and `SegmentAllocator`s.

The prototype API needs to allocate native memory at various points, which is then passed to native. These
can be as small as segments which will receive a result pointer, or can be segments to be filled with data.
It could be enough to allocate small segments in the [global arena](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/lang/foreign/Arena.html#global()). We need to check whether large segments are ever allocated;
another solution would be to implement a `SmallSlicedArena` helper to use as the `SegmentAllocator` in a lot
of these instances.

### JavaDoc

The `C` API is almost entirely documentation-free, at the API.
Java APIs traditionally come with JavaDoc for all the methods (and sometimes the classes).
We can extract what documentation exists within the `C++` API using `clang`. For instance,
the following processes `options.h` for comments and filters the output to the `WriteOptions`
section:
```
clang++ -std=c++20 -extract-api -fparse-all-comments --product-name=JavaHeaderDocs -I. -I./include -x c++-header -Xclang -ast-dump=json -Xclang -ast-dump-filter=WriteOptions include/rocksdb/options.h > dbwriteoptions.json
```
The Python generates segments by (in `auto_simple_bindings/py`):
```
['clang++', '-std=c++20', '-Wno-pragma-once-outside-header', '-I.', '-I./include', '-x', 'c++', '-Xclang', '-ast-dump=json', '-Xclang', '-ast-dump-filter=ReadOptions', '-fsyntax-only', 'include/rocksdb/options.h']
```
* ReadOptions, DBOptions, AdvancedColumnFamilyOptions, ColumnFamiltyOptions, WriteOptions,FlushOptions,
FlushWALOptions,

### Code Generation Tools

We have wondered whether code generation tools have a further role to play.
[Spoon](https://spoon.gforge.inria.fr/)
> Spoon is an open-source library to analyze, rewrite, transform, transpile Java source code.
> It parses source files to build a well-designed AST with powerful analysis and transformation API.
> It supports modern Java versions up to Java 25.

Contrast with [Java Poet](https://github.com/palantir/javapoet)
> JavaPoet is a Java API for generating .java source files.

> Source file generation can be useful when doing things such as annotation processing or interacting with metadata files
> (e.g., database schemas, protocol formats).
> By generating code, you eliminate the need to write boilerplate
> while also keeping a single source of truth for the metadata.

We have already proposed that Java Poet is an appropriate back end generating API for our current little code
generation tool. Poet only outputs code. By contrast, Spoon inputs Java as well as outputting it, so we can
envisage it as a post-processor for the `jextract`-ed low-level API, possibly folding in the JSON structures
output by the `C` API generator.

After running `jextract`, the output Java loses useful type information, because native objects are always just
`MemorySegment`s. So we cannot build the high-level API we need solely by post-processing.
The perfect tool would be a combination of `jextract` and Spoon, a way to get `C` structures into a situation
where we can build high-level Java objects out of them.

### Native object ownership

Still an issue.

Double `close()`, particularly of `AutoCloseable` objects. Do we need to handle it in a similar way to the
old API, i.e. ownership and null or non-null handles (in this case `MemorySegment`s). Or is there any clever way
of doing the shared pointer C++ stuff that we prototyped years ago ?

### Scope the rest of the API

We need to review what is in `c_base.h` and `c_base.cc` - for example, all the `rocksdb_multi_get_X(...)` method variants.
There are other functions also (we should list them) and consider whether they can be treated analogously to how
we decide to treat `rocksdb_multi_get_X(...)`. As you would expect, these methods are all exposed to Java via the
`jextract` processing we do, but this produces a very low-level API (raw `MemorySegment`s) which still demands a wrapper, in the spirit of our experimental fluent API for simple `get()` and `put()`.

### Iterators

Look at implementing efficient iterators. Do variants fall out of the generated API, or does it need more support ?

### JavaDoc

Generating Javadoc from the C/C++ documentation. Is it preserved anywhere ?
Can we get it, perhaps by enhancing the extraction tool. Can we preserve it ? Can we forward it ?

### CI

CI builds don't currently work for this branch. We probably just need to install some of the tools.

### How to assess new API
- Does it flow nicely ? UX of the programmer.
- How much boilerplate is needed ?
- How automated is it ? Does new stuff that appears in the `C` API just appear ?
- Does it deliver the performance that is on offer ?

### Development/Maintenance cost

We would like to keep the Java API in sync with the `C` API at zero effort. This demands automation.

## Plans

### Alternative Approaches
* How does `jpassport` compare to `jextract` as a basis for an API ?
* Is there a possibility of rolling our own ?
  * Post-processing via JavaParser or [Spoon](https://tomassetti.me/analyze-generate-and-transform-java-code/)

#### JPassport
* JPassport appears to have been very minimally tested on MacOS
  * Lots of crashes when I try to do what it says to do
  * But perhaps that is only that I have been using it in a non-typical way ?
    * Trying `PassportFactory.link()` now
  * `PassportFactory.link()` may be the canonical way to approach it.
    * Generates FFM method calls to implement a Java interface.
    * We would need to specify each interface / method that we want to use, manually.

### Platform Stability
* Is the RocksDB Java API stable across important platforms ?
  * `i386` vs `x86-64`
  * 32-bit vs 64-bit ARM
  * ARM vs Intel