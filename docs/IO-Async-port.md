# Reviewing the IO-Async port

The reference source is [Paul Evans’s IO-Async 0.805](https://cpan.metacpan.org/authors/id/P/PE/PEVANS/IO-Async-0.805.tar.gz). Each adapted source file and test identifies its upstream file.

| IO-Async source | Corresponding code | What to compare |
| --- | --- | --- |
| `IO/Async/Channel.pm` | Future-IO-Routine, `lib/Future/IO/Channel.pm` | Codec selection, native length prefix, blocking worker calls, queued parent receives and EOF |
| `IO/Async/Routine.pm` | Future-IO-Routine, `lib/Future/IO/Routine.pm` and `Routine/_Fork.pm` | Channel setup and adoption, sharing a channel between workers, ordered arguments and exit callbacks |
| `IO/Async/Function.pm` | Future-IO-Function, `lib/Future/IO/Function.pm` | Named arguments, callback forms, pending priorities, 1–8 workers and the Routine subclass |
| `IO/Async/Internals/FunctionWorker.pm` | Future-IO-Function, `lib/Future/IO/Function/_Worker.pm` | Worker initialization, list context, return and exception records |

## Running the comparisons

Check out both distributions side by side. From Future-IO-Function, with the author dependencies installed, run

```sh
prove -I../Future-IO-Routine/lib -l xt/io-async.t
FIO_TEST_BACKEND=UV prove -I../Future-IO-Routine/lib -lr t
(cd ../Future-IO-Routine && FIO_TEST_BACKEND=UV prove -lr t)
```

The first test runs both implementations. It passes records in both directions, compares Routine exit events, starts a pool with default settings and compares callback order and Future outcomes. Install both Sereal modules to exercise that codec as well as Storable. The numbered tests in each distribution adapt the corresponding upstream tests to the Future::IO lifecycle.

## Differences to review

* The application selects its Future::IO backend. A Routine starts at construction. A Function starts on `start` or the first accepted call. Neither needs to be added to an IO::Async loop.
* The worker models are POSIX fork and spawn. Spawn passes dedicated descriptors to a fresh interpreter, leaving standard output available to the application. Fork setup handles `env` and `chdir`.
* The parent can await Channel writes and writer close. A cancelled receive still consumes its position in the queue. Storable and Sereal share the upstream frame format. Encoded messages have a 16 MiB default limit.
* Initializers run at worker startup. If initialization fails, the worker reports the error to its first assigned call. The pool can bound waiting work with `max_pending`. The default queue is unlimited.
* Future::Selector owns the pool’s pending exchanges and cleanup. A Routine joins its channel closes, drains and PID wait. The one `retain` is for unfinished cleanup when the Routine or a failed launch exception is destroyed and there is no longer an owner to await it.

The module POD describes the current API.
