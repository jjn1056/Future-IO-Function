# NAME

Future::IO::Function - Run blocking Perl functions in workers with Future::IO

# SYNOPSIS

    use v5.26;
    use warnings;
    use Future::AsyncAwait;
    use Future::IO;
    use Future::IO::Function;

    Future::IO->load_best_impl;

    my $size = Future::IO::Function->new(
        code => sub {
            my ($path) = @_;
            my @stat = stat $path or die "stat $path: $!\n";
            return $stat[7];
        },
    );

    my $bytes = await $size->call(args => [$^X]);
    say "The Perl executable is $bytes bytes";

    await $size->stop;

# DESCRIPTION

A `Future::IO::Function` runs a Perl function in a pool of child
processes. Use it for work that would otherwise hold up the event
loop, such as a long calculation or a call to a blocking library.

For a single invocation, ["call\_once"](#call_once) runs the function in a fresh child
and collects it before returning the result.

For repeated work, create the Function once. Each ["call"](#call) returns a new
[Future](https://metacpan.org/pod/Future) for one invocation. In the ["SYNOPSIS"](#synopsis), `$size` represents the operation
of finding a file's size. You can ask it about several files before
waiting for any of the answers.

Each worker handles one call at a time. The pool starts with one worker
by default and can grow to eight. It assigns calls of equal priority
in submission order. With several workers the replies can arrive in
any order.

The same child can run your function many times. A change to a variable
in that child can affect its next call. Other workers and the parent
have their own copies. For predictable results, pass everything the
function needs in its arguments.

Each worker is a [Future::IO::Routine](https://metacpan.org/pod/Future%3A%3AIO%3A%3ARoutine) with two [Future::IO::Channel](https://metacpan.org/pod/Future%3A%3AIO%3A%3AChannel)
objects, one for arguments and one for replies. A [Future::Selector](https://metacpan.org/pod/Future%3A%3ASelector)
watches the workers' calls and cleanup. Use a Routine directly
if you need to send progress reports or exchange several messages
during a single operation.

This is an attempt to make a [Future::IO](https://metacpan.org/pod/Future%3A%3AIO) version of
[IO::Async::Function](https://metacpan.org/pod/IO%3A%3AAsync%3A%3AFunction), for better or worse.

## Requirements

`Future::IO::Function` requires **Perl 5.26** or later on a POSIX
system with `fork`. Install [Future::IO::Routine](https://metacpan.org/pod/Future%3A%3AIO%3A%3ARoutine) 0.002000 or later.
The scripts in `examples/` use Perl 5.40.

Choose a [Future::IO](https://metacpan.org/pod/Future%3A%3AIO) implementation before starting the pool or
making a call. The synopsis uses ["load\_best\_impl" in Future::IO](https://metacpan.org/pod/Future%3A%3AIO#load_best_impl). If your
application already configures Future::IO, omit that call.

The backend must support `poll`, `sleep` and `waitpid` for a specific
PID. Automatic selection does not check for `waitpid`. If an operation
is missing, `start` or `call` fails with `worker` before launching a
child. Leave collection of worker PIDs to the backend.

# PARAMETERS

Pass the following named parameters to ["new"](#new). Supply either `code`
or both `module` and `func`. See ["configure"](#configure) for the settings you
can change on an existing pool.

## code => CODE

The function to run in each worker. The worker calls it in list
context with the arguments supplied to ["call"](#call).

    my @result = $code->(@args);

The result list becomes the result of the call's Future.

## init\_code => CODE

An optional initializer for `code`. Each worker calls it once,
without arguments, before waiting for its first request. Use it to
open a database connection or load data the worker will reuse.
Replacement workers run their own initializers.

## module => STRING

The name of a Perl module containing the function. Each worker loads
the module with `require`. The parent need not load it.

## func => STRING

The bare name of a function in `module`. The worker looks it up with
`can` and passes just the arguments from the call. There is no class
argument.

    my $sum = Future::IO::Function->new(
        model  => 'spawn',
        module => 'List::Util',
        func   => 'sum',
    );

    my $total = await $sum->call(args => [10, 20, 30]);
    say $total;     # 60
    await $sum->stop;

## init\_func => STRING or ARRAY

An optional initializer in the same module. Give its bare name to
call it without arguments, or an array reference containing the name
followed by its arguments.

    module    => 'MyApp::Reports',
    func      => 'build_report',
    init_func => ['connect', $dsn],

The pool encodes the names and initializer arguments when it accepts
the configuration. It throws if they cannot be encoded or exceed
`max_frame_size`. If loading the module, finding a function or running
either type of initializer fails, the first call assigned to that
worker fails with `init` and the worker retires.

## model => STRING

The default `fork` runs a callback or named function in a copy of the
parent process. `spawn` runs a named function in a fresh Perl
interpreter. It requires `module` and `func` and rejects `code`,
`init_code`, `setup` and `keep_fds`. Both models require `fork`.
See ["Process lifetime"](#process-lifetime).

## min\_workers => INT

The minimum number of workers to keep running. Supply a nonnegative
integer. The default is 1. Set it to 0 to start workers only on demand.

## max\_workers => INT

The largest number of workers the pool may own. The default is 8.
Supply a positive integer at least as large as `min_workers`. Set
both limits to the same value for a fixed pool.

The pool uses the idle worker with the lowest ID before starting
another. A retiring worker or a failed launch with a registered PID
counts toward the maximum until collection.

## max\_worker\_calls => INT

Retire a worker after this many assignments. Supply a positive integer
or omit it for unlimited reuse. Failures and calls cancelled after
assignment count. The named worker's configuration message is separate.

## idle\_timeout => NUM

A finite number of seconds. Fractions are allowed. Zero, `undef` or
omission disables idle retirement. Negative values are invalid.

When more than `min_workers` workers are idle and no calls are waiting,
the pool starts one timer. Taking the last idle worker cancels it.
On expiry the pool retires at most one idle worker, choosing the
highest ID and respecting the minimum. If the idle count still exceeds
the minimum, a fresh interval starts.

## exit\_on\_die => BOOL

By default a worker can serve another call after its function throws.
Set this to 1 to retire the worker on an exception, including a
structured application failure. A successful return that cannot be
encoded still allows reuse if the worker sends a short failure reply.

## max\_pending => INT

Limit the number of calls waiting for assignment. Supply a positive
integer or use `undef` for the default unlimited queue. With four
workers and `max_pending => 100` the pool can hold four assigned
calls plus 100 waiting calls. See ["pending"](#pending) and ["when\_writable"](#when_writable).

Each waiting call holds its encoded arguments in memory. At the default
frame limit, 100 full frames alone occupy about 1.56 GiB. Allow room
for active calls, Perl objects and data held by producers too.

## codec => STRING

`Sereal` or `Storable`. The default is Sereal if both
[Sereal::Encoder](https://metacpan.org/pod/Sereal%3A%3AEncoder) and [Sereal::Decoder](https://metacpan.org/pod/Sereal%3A%3ADecoder) are available, otherwise
[Storable](https://metacpan.org/pod/Storable). Explicitly requesting an unavailable codec throws.

## max\_frame\_size => INT

The size limit in bytes for each encoded request, reply and named
worker description. The default is 16 MiB (16,777,216 bytes), excluding
the four-byte length header. The range is 1 through 4,294,967,295.

## setup => ARRAY

    setup => [env => { LANG => 'C' }, chdir => $workdir],

For `fork`, supply an array reference of ordered pairs. The pool
copies the steps at validation. Each worker applies them before loading
the named application module or running the initializer or callback.
`env` replaces the entire environment. `chdir` changes the working
directory. Other operations throw during validation. A failed step
prevents application code from running and fails an affected call with
`worker`.

## keep\_fds => ARRAY

For `fork`, an array reference of live filehandles to keep in each
child. The default is an empty list. Numeric descriptors are invalid.
Keep the handles open for subsequent forks, including replacements.

# METHODS

The examples use `await` from [Future::AsyncAwait](https://metacpan.org/pod/Future%3A%3AAsyncAwait). At the top level
you can also call `get` on a Future to wait for its result.

`start`, `configure`, `restart` and `stop` each return a Future
that succeeds with an empty list. See ["CANCELLATION"](#cancellation) for what happens
if you cancel a call or stop waiting for a change to the pool.

## new

    my $function = Future::IO::Function->new(
        code             => \&lookup,
        init_code        => \&connect_to_database,
        min_workers      => 1,
        max_workers      => 4,
        idle_timeout     => 60,
        max_worker_calls => 1000,
        max_pending      => 100,
    );

Checks the ["PARAMETERS"](#parameters) and throws on invalid input. Construction
needs no event loop and starts no workers. The first successfully
encoded call starts the pool. Use ["start"](#start) to launch the minimum
in advance.

## call\_once

    my $bytes = await Future::IO::Function->call_once(
        code => sub {
            my ($path) = @_;
            my @stat = stat $path or die "stat $path: $!\n";
            return $stat[7];
        },
        args => [$^X],
    );

This class method creates a private pool for one call and starts
["stop"](#stop) immediately. The returned Future delivers the result list or
failure after the worker has been collected. If cleanup fails, the
Future reports that failure. If the call also failed, the pool warns
with the original error.

`args` defaults to `[]` when omitted. The other options go to ["new"](#new)
with `max_workers` fixed at one. You can supply `code` or a named
function with `module` and `func`. Invalid arguments throw in the
caller. Keep the returned Future or await it directly.

Cancelling the Future stops waiting. The job and child cleanup continue
while the event loop runs. An abandoned failure produces a warning.
If shutdown must wait for the work, keep the original Future and await it.

Each `call_once` starts its own worker. For repeated or concurrent work,
use one pool and ["call"](#call) to reuse workers and bound concurrency.

## call

    my $future = $function->call(args => [$key, \%options]);
    my ($row, $count) = await $future;

Schedules one invocation and returns a Future. The pool assigns the
call to an idle worker or starts another if the limits permit.
Otherwise the call waits for the next free worker.

The Future preserves the entire result list. In particular, `return`,
`return undef` and `return []` give zero values, one undefined value
and one empty array reference respectively. If the function throws,
the Future fails. See ["FAILURES"](#failures).

Pass the following named arguments and, optionally, the callbacks
under ["call in void context"](#call-in-void-context). Invalid arguments throw in the caller.

### args => ARRAY

Required. Pass an array reference, including `[]` for no arguments.
The worker receives the elements in order. The pool encodes them
before `call` returns, even when all workers are busy. You can change
the original data afterwards without affecting the call.

Pass ordinary Perl data such as numbers, strings, arrays and hashes.
Open files and database connections in the worker. Encoding requests
and decoding replies take time on the parent's event loop.

### priority => NUM

    my $job = $function->call(args => \@args, priority => 10);

A finite number. The default is zero. A nonzero priority puts a call
ahead of the first waiting call with a lower priority. Zero always
appends to the queue, even after a negative priority. Equal priorities
keep submission order. A queued call never interrupts a running one.

## call in void context

If you discard the Future, supply either `on_result` or both
`on_return` and `on_error`. These callbacks run in the parent.
You can also keep the Future when using callbacks.

### on\_return => CODE and on\_error => CODE

    $function->call(
        args      => [$id],
        on_return => sub { my @values = @_; report_result(@values) },
        on_error  => sub {
            my ($message, $category, @details) = @_;
            warn "$message\n";
        },
    );

`on_return` receives all the values returned by the function.
`on_error` receives the full failure list, starting with the message.

### on\_result => CODE

One callback handles both outcomes. Its first argument is a tag.

    $on_result->('return', @values);
    $on_result->('error', $category, @details);

The error form omits the message. If the function throws
`["Unknown ticket", "missing", 42]`, `on_result` receives
`("error", "missing", 42)`. Use `on_error` if you need the text.

## pending

    my $waiting = $function->pending;

Counts calls waiting for a worker, including those still encoding and
those on either side of a restart. Assignment, cancellation or failed
encoding releases a place.

At `max_pending`, `call` returns an already failed Future with
`($message, "overloaded", $limit)` before encoding the arguments
or launching a worker. Priority cannot make room in a full queue.

## when\_writable

    await $function->when_writable;
    my $job = $function->call(args => [$date]);

Returns a fresh Future that succeeds with an empty list when the
queue has room. This is immediate for an open, unlimited queue.

A wakeup reserves no space. All current waiters wake when a place
opens, so another producer may take it before you call. Check the
result of every submission.

Keep one outstanding wait per producer. Cancelling a waiter removes
it immediately. The pool holds no arguments for waiting producers.
["stop"](#stop) fails outstanding and new waits with `stopped`.

## start

    await $function->start;

Launches the minimum number of workers. With a zero minimum, `start`
checks the backend and leaves the pool empty. Repeating `start` fills
any shortfall. Concurrent starts share one operation. During a resize
or restart, `start` waits for that change.

`start` waits for open channels, PID registration and, for named
workers, the initial configuration write. A worker can still be running
its initializer when `start` succeeds. If initialization fails, the
first call assigned to that worker reports the error.

If a launch fails, the pool collects the workers added by that attempt
and fails `start` with `worker`. Existing healthy workers stay
available. Waiting calls can still start workers on demand.

The pool replaces lost workers to maintain the minimum. If a background
replacement fails to launch or exits before handling a call, the pool
waits for another submission or explicit `start` before trying that
place again. Unattended launch failures produce a warning.

## configure

    await $function->configure(min_workers => 2, max_workers => 8);
    await $function->configure(code => \&new_lookup);

Validates the proposed settings together. Invalid input throws before
anything changes. Before the first start or call, `configure` simply
stores the new settings. An empty change does nothing.

- Worker bounds and idle timeout

    Change `min_workers`, `max_workers` and `idle_timeout` together as
    needed. Raising the minimum starts more workers. Lowering the maximum
    closes surplus idle workers and lets busy workers finish before retiring.
    The Future waits for the launches and retirements required by the change.

- Retirement policy

    `exit_on_die` and `max_worker_calls` apply to the next assignment.
    A running call keeps its policy. Workers keep their counts and retire
    before reuse if already at a new, lower limit.

- Worker code or setup

    Changing `code`, `init_code`, `module`, `func`, `init_func` or
    `setup` initiates a ["restart"](#restart). All settings in that change take
    effect together on the new workers. Switching between a callback and
    a named function clears the previous initializer.

- Fixed settings

    Choose `model`, `codec`, `max_frame_size`, `keep_fds` and
    `max_pending` at construction. Changing them requires a new pool.

A conflicting configuration during startup, restart or resize fails
with `busy`. A restart during a live resize also fails with `busy`.
If launching workers with the new settings fails, the Future fails with
`worker` and those settings stay in force.

## restart

    my $old = $function->call(args => [$id]);
    my $change = $function->restart;
    my $new = $function->call(args => [$id], priority => 10);
    await $change;

Finishes earlier calls with the old workers and settings, including
calls still encoding. Later calls take their snapshots immediately
and wait. Even a higher priority cannot move a call across a restart.

The pool collects the old workers, launches the new minimum and resumes
dispatch. If the minimum is zero, workers start on demand. `restart`
can finish while a later call is still running.

A new worker starts with its own state. A fork copies the parent at
launch, even if the new worker will finish an older request. Pass
per-call state as arguments.

On a new pool, `restart` acts like `start`. Repeated restarts share
the pending change. A restart during initial startup waits for that
startup and shares any failure. If collection fails during the
change, the pool stops accepting work. Waiting calls and the restart
fail with `worker`. `stop` reports the cleanup failure too.

## stop

    await $function->stop;

Stops accepting work permanently. New calls, starts, restarts and
configuration changes fail with `stopped`. A pending change
superseded by `stop` also fails with `stopped`.

The pool finishes accepted calls under their respective settings,
even across a restart. It can launch workers to finish that work.
It then closes the channels and waits for every child to exit,
including any child whose launch failed after PID registration.

Repeated calls wait for the same shutdown. Individual call failures
stay on the call Futures. If cleanup fails, for example because the
backend lost a child's exit status, `stop` fails with `worker` after
the pool has accounted for all workers.

Await shutdown before stopping the event loop. There is no automatic
kill deadline. A call that never returns can prevent `stop` from
finishing.

## workers

    my $total = $function->workers;

Counts all worker processes owned by the pool, including workers
starting up or waiting to be reaped.

## workers\_busy

    my $busy = $function->workers_busy;

Counts workers with an assigned call. A named worker already assigned
a call counts as busy during the initial configuration write.

## workers\_idle

    my $idle = $function->workers_idle;

Counts workers available for another call. A worker starting up without
a call or closing down can be neither busy nor idle, so the two counts
need not add up to `workers`.

## codec

    my $codec = $function->codec;

Returns the selected codec name, `Sereal` or `Storable`.

# EXAMPLES

The following examples use the imports and backend selection from the
["SYNOPSIS"](#synopsis).

## Making several calls at once

To check several files, replace the single call and `stop` in the
synopsis with the following. All the calls are submitted before the
parent waits. The loop prints the sizes in argument order even when
a later call finishes first.

    my @paths = @ARGV ? @ARGV : ($^X, $0);
    my @calls = map { $size->call(args => [$_]) } @paths;

    for my $i (0 .. $#paths) {
        my $call = $calls[$i]->await;
        if ($call->is_failed) {
            warn scalar $call->failure;
            next;
        }
        say "$paths[$i] ", $call->get, " bytes";
    }
    await $size->stop;

## Returning extra information on failure

Throw an unblessed array reference to supply the message, category and
details of a failed Future. Here the caller can identify the bad line
without parsing the error message.

    my $parse = Future::IO::Function->new(
        code => sub {
            my ($line) = @_;
            my ($name, $value) = split /=/, $line, 2;
            die ["Expected name=value", "syntax", $line]
                unless defined $value;
            return ($name, $value);
        },
    );

    my ($key, $value) = await $parse->call(args => ["port=8080"]);
    say "$key is $value";                       # port is 8080

    my $bad = $parse->call(args => ["port"])->await;
    if ($bad->is_failed) {
        my ($message, $category, $line) = $bad->failure;
        say "$category error in '$line'";       # syntax error in 'port'
    }
    await $parse->stop;

`await $future` throws on failure. The method `$future->await`
waits for the Future to become ready and returns the Future itself,
so you can inspect its failure.

## Keeping state in one worker

Set `max_workers => 1` to send every call to the same worker
while it lives. Restarting the pool creates a new worker and runs
the initializer again.

    my $count;
    my $next = Future::IO::Function->new(
        max_workers => 1,
        init_code   => sub { $count = 0 },
        code        => sub { return ++$count },
    );

    say await $next->call(args => []);     # 1
    say await $next->call(args => []);     # 2
    await $next->restart;
    say await $next->call(args => []);     # 1
    await $next->stop;

The parent's `$count` is still undefined. Worker replacement also
resets the counter. Store any state that must survive a worker exit
outside the worker.

## Running the example scripts

From the distribution root, with Perl 5.40 or later and
Future-IO-Routine installed, run

    perl -Ilib examples/totals.pl
    perl -Ilib examples/ledger.pl

With sibling checkouts you can add `-I../Future-IO-Routine/lib`
to either command.

`examples/totals.pl` runs [List::Util](https://metacpan.org/pod/List%3A%3AUtil) in a fresh interpreter. A
checkout jumps ahead of a waiting batch. The producer waits for
space before submitting the last batch.

`examples/ledger.pl` uses [DBI](https://metacpan.org/pod/DBI) and [DBD::SQLite](https://metacpan.org/pod/DBD%3A%3ASQLite) to demonstrate a
connection owned by one worker. A duplicate ticket rolls back and the
next sale commits on the same connection.

`examples/job-server.pl` runs [Conduit](https://metacpan.org/pod/Conduit) and two Functions on UV.
One POST queues both calculations. GET shows the clock ticking and
the results arriving. See the script for the `curl` commands.

    cpanm Conduit Future::IO::Impl::UV
    perl -Ilib examples/job-server.pl

For the totals and ledger examples, set `PERL_FUTURE_IO_IMPL` to try
a particular backend first.

    PERL_FUTURE_IO_IMPL=UV perl -Ilib examples/totals.pl

# FAILURES

Bad options throw in the parent. A failed call supplies the following
values to `on_error` or to the caller inspecting the Future.

    my ($message, $category, @details) = $future->failure;

The pool uses these categories for calls. For errors specific to
changes in the pool, see ["configure"](#configure), ["restart"](#restart) and ["stop"](#stop).

- error

    The function threw an ordinary exception. The worker removes the final
    newline from its message. An unblessed array reference supplies its
    own failure list. Its first element must be a true value or the call
    fails with `error`. See ["Returning extra information on failure"](#returning-extra-information-on-failure).

- init

    The worker could not load the application module, find a function or
    run the initializer. The first assigned call reports the error and
    the worker retires.

- encode

    The pool could not encode a request within `max_frame_size`, or the
    worker could not encode its result or exception. The worker tries to
    send a short failure reply. If even that cannot fit, the call fails
    with `worker`.

- worker

    The backend was unavailable, a worker failed to start, a channel
    broke or the worker exited without replying. A later call can start
    a replacement.

- overloaded

    The queue was full at submission. The first detail is the configured
    `max_pending` limit.

- stopped

    The pool has stopped accepting work. Create another Function to make
    more calls.

The pool never retries a lost call. Its side effects may already have
happened. Application exceptions can use any category, including
`worker` or `overloaded`. A category alone cannot tell you whether
it is safe to repeat a call.

A complete reply stands even if the worker then dies. An abnormal exit
after a reply or while idle produces one warning with the PID and exit
details. When a lost reply already failed the call, there is no second
exit warning.

# CANCELLATION

Cancelling a queued call removes it. After assignment the worker
continues, even if the caller cancels the Future. The pool reads the
reply before reusing that worker and warns if the abandoned call fails.

Each call to `start`, `configure`, `restart` or `stop` returns an
independent Future. Cancelling one leaves the operation running.

For a small group sharing a call, keep the original Future and give
each caller `$future->without_cancel`. Cancelling one caller's
Future leaves the call running, but the call can retain that Future
until it settles. Read an already settled result directly. Some versions
of [Future::XS](https://metacpan.org/pod/Future%3A%3AXS) can retain observers created after completion.
If callers frequently come and go, attach one completion callback and
remove departing callers from your own list.

# NOTES

## Process lifetime

Create a pool in the process that will submit the calls. Submitting work,
waiting for capacity or managing a pool inherited across a fork throws.
Open a separate database connection in each initializer. Child processes
leave via `POSIX::_exit`. Finish transactions and flush any buffered
output inside the function.

`spawn` executes a fresh `$^X` without a shell. The interpreter
must be able to load both distributions, the application module and
the chosen codec. It receives the string directories from the
parent's `@INC` in order. Loader hooks stay in the parent. Failure
to start the interpreter or load the worker can fail a call with
`worker`. There is no fallback to `fork`.

List any extra handles a forked worker needs in `keep_fds`. For
example, a callback that reads from a pipe needs the read end.

    my $reader = Future::IO::Function->new(
        keep_fds => [$read],
        code     => sub { read_record($read) },
    );

Before running setup the worker disconnects unrelated inherited
descriptors, keeping its standard streams, private channels and listed
handles. The parent's copies stay open. See [Future::IO::Routine](https://metacpan.org/pod/Future%3A%3AIO%3A%3ARoutine)
for details of descriptor handling.

Only run trusted code in the workers. The private channels carry
serialized Perl data and provide no sandbox.

## Serialization hooks

`call` reserves a place before encoding its arguments. A hook such as
`STORABLE_freeze` can submit another call, change the worker code or
start shutdown. Dispatch waits until preparation finishes. Never wait
synchronously on this pool from a hook. If encoding fails, the reservation
is released and the next queued call can proceed.

# SEE ALSO

[Future::IO](https://metacpan.org/pod/Future%3A%3AIO), [Future::IO::Routine](https://metacpan.org/pod/Future%3A%3AIO%3A%3ARoutine), [Future::IO::Channel](https://metacpan.org/pod/Future%3A%3AIO%3A%3AChannel),
[Future::AsyncAwait](https://metacpan.org/pod/Future%3A%3AAsyncAwait), [Future](https://metacpan.org/pod/Future)

# AUTHOR

John Napiorkowski <jjnapiork@cpan.org>

# COPYRIGHT AND LICENSE

Copyright 2026 John Napiorkowski. Portions copyright Paul Evans.

This is free software. You may redistribute it or modify it under
the same terms as Perl 5 itself.
