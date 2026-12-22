use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Function;

alarm 30;
my $sereal = eval { require Sereal::Encoder; require Sereal::Decoder; 1 };
my $auto = Future::IO::Function->new(code => sub { 1 });
is $auto->codec, $sereal ? 'Sereal' : 'Storable', 'prefer Sereal if available';
my $unspecified = Future::IO::Function->new(code => sub { 1 }, codec => undef);
is $unspecified->codec, $auto->codec, 'undef codec retains auto-selection';
$auto->stop->get;
for my $codec (qw(Storable Sereal)) {
    subtest $codec => sub {
        plan skip_all => 'optional Sereal modules not installed' if $codec eq 'Sereal' && !$sereal;
        my $fn = Future::IO::Function->new(
            codec => $codec,
            code => sub {
                return sub {} if @_ && $_[0] eq 'bad';
                return @_;
            },
        );
        my @values = ("\x{03bb}", "\0\xff", undef, 0, '', [1, 2], { value => 42 });
        is [$fn->call(args => [@values])->get], \@values, 'list, text, bytes and nested data';
        is [$fn->call(args => [])->get], [], 'empty result list';
        my $large = "a\0\xff" x 150_000;
        ok $fn->call(args => [$large])->get eq $large, 'message exceeds a socket buffer';
        my $bad_arg = $fn->call(args => [sub {}]);
        ok $bad_arg->is_failed, 'cannot encode argument';
        is(($bad_arg->failure)[1], 'encode');
        my $bad_return = $fn->call(args => ['bad'])->await;
        is(($bad_return->failure)[1], 'encode', 'cannot encode result');
        is scalar $fn->call(args => ['again'])->get, 'again', 'round trip after errors';
        $fn->stop->get;

        subtest 'bounded requests and replies' => sub {
            my $pool = Future::IO::Function->new(
                codec => $codec, max_frame_size => 1024,
                code => sub {
                    my ($op) = @_;
                    return () if $op eq 'none';
                    return undef if $op eq 'undef';
                    return [] if $op eq 'array';
                    die ['duplicate', 'ledger', 101] if $op eq 'duplicate';
                    die ['message only'] if $op eq 'message';
                    die "broken\n" if $op eq 'exception';
                    die 'x' x 2048 if $op eq 'huge exception';
                    return 'x' x 2048 if $op eq 'huge result';
                    return sub {} if $op eq 'coderef';
                    return $$;
                },
            );
            my $huge = $pool->call(args => ['x' x 2048]);
            ok $huge->is_failed, 'oversized argument fails immediately';
            is (($huge->failure)[1], 'encode', 'argument too large');
            is $pool->workers, 0, 'no worker assigned';
            my $pid = $pool->call(args => ['pid'])->get;
            is [$pool->call(args => ['none'])->get], [], 'empty list';
            is [$pool->call(args => ['undef'])->get], [undef], 'one undefined value';
            is [$pool->call(args => ['array'])->get], [[]], 'one empty array';
            is [$pool->call(args => ['duplicate'])->await->failure], ['duplicate', 'ledger', 101], 'tuple preserved';
            is [$pool->call(args => ['message'])->await->failure], ['message only'], 'message-only failure';
            is [$pool->call(args => ['exception'])->await->failure], ["broken", 'error'], 'ordinary exception';
            is scalar $pool->call(args => ['pid'])->get, $pid, 'same worker after exceptions';
            for my $op ('huge result', 'huge exception', 'coderef') {
                is (($pool->call(args => [$op])->await->failure)[1], 'encode', "$op gets a compact error");
                is scalar $pool->call(args => ['pid'])->get, $pid, "same worker after $op";
            }
            $pool->stop->get;
        };

        subtest 'retirement depends on whether the callback threw' => sub {
            my $pool = Future::IO::Function->new(
                codec => $codec, max_frame_size => 1024, exit_on_die => 1,
                code => sub {
                    return 'x' x 2048 if $_[0] eq 'return';
                    die ['duplicate', 'encode', 101] if $_[0] eq 'throw';
                    die ['duplicate', 'ledger', sub {}] if $_[0] eq 'unencodable';
                    return $$;
                },
            );
            my $pid = $pool->call(args => ['pid'])->get;
            is (($pool->call(args => ['return'])->await->failure)[1], 'encode', 'oversized success');
            is scalar $pool->call(args => ['pid'])->get, $pid, 'successful callback keeps the worker';
            is [$pool->call(args => ['throw'])->await->failure], ['duplicate', 'encode', 101],
                'application may use the encode category';
            my $next = $pool->call(args => ['pid'])->get;
            isnt $next, $pid, 'structured exception replaced the worker';
            is (($pool->call(args => ['unencodable'])->await->failure)[1], 'encode', 'compact failure');
            isnt scalar $pool->call(args => ['pid'])->get, $next, 'compact failure retained throw status';
            $pool->stop->get;
        };

        subtest 'small frame limits' => sub {
            # A short diagnostic fits 64 bytes. The smaller limit admits
            # an empty request but cannot hold even a minimal failure.
            for my $case ([64, 'encode'], [$codec eq 'Storable' ? 32 : 16, 'worker']) {
                my ($limit, $category) = @$case;
                my $pool = Future::IO::Function->new(
                    codec => $codec, max_frame_size => $limit, code => sub { 'x' x 2048 },
                );
                my $failed = $pool->call(args => [])->await;
                is (($failed->failure)[1], $category, "failure with $limit byte frames");
                $pool->stop->get;
            }
        };

        subtest 'a large init error still retires the worker' => sub {
            pipe(my $read, my $write) or die $!;
            my $fail = 1;
            my $pool = Future::IO::Function->new(
                max_workers => 1,
                codec => $codec, max_frame_size => 1024, keep_fds => [$write],
                init_code => sub {
                    syswrite($write, "$$\n") or die $!;
                    die 'x' x 2048 if $fail;
                },
                code => sub { $$ },
            );
            my $failed = $pool->call(args => []);
            $fail = 0; # Only the next fork sees this change.
            my $next = $pool->call(args => []);
            is (($failed->await->failure)[1], 'init', 'compact reply reports initialization failure');
            my $pid = $next->get;
            is scalar $pool->call(args => [])->get, $pid, 'replacement stays usable';
            $pool->stop->get;
            close $write or die $!;
            my @pids = <$read>;
            chomp @pids;
            is scalar @pids, 2, 'one initialization per worker';
            isnt $pids[0], $pid, 'failed worker replaced';
            is $pids[1], $pid, 'second worker handles queued call';
        };
    };
}
done_testing;
