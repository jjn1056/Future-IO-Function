use v5.26;
use warnings;
use Test2::V0;
use Future::IO::Impl::IOAsync;
use Future::IO::Channel;
use Future::IO::Function;
use IO::Async::Loop;
use IO::Async::Routine 0.805;
use Future::IO::Routine;
use IO::Async::Channel 0.805;
use IO::Async::Function 0.805;

alarm 30;
my $loop = IO::Async::Loop->new;

for my $codec (qw(Storable Sereal)) {
    subtest "$codec frames in both directions" => sub {
        skip_all 'optional Sereal unavailable' if $codec eq 'Sereal'
            && !eval { require Sereal::Encoder; require Sereal::Decoder; 1 };
        for my $from (qw(IO::Async::Channel Future::IO::Channel)) {
            my $to = $from eq 'IO::Async::Channel' ? 'Future::IO::Channel' : 'IO::Async::Channel';
            pipe(my $rd, my $wr) or die $!;
            my $sender = $from->new(codec => $codec);
            my $reader = $to->new(codec => $codec);
            $sender->setup_sync_mode($wr);
            $reader->setup_sync_mode($rd);
            $sender->send([ { text => "\x{3bb}", bytes => "\0\xff" }, undef, 0 ]);
            $sender->send_encoded($sender->encode([2]));
            $sender->close;
            is $reader->recv, [ { text => "\x{3bb}", bytes => "\0\xff" }, undef, 0 ], "$from to $to";
            is $reader->recv, [2], 'next encoded record';
            is $reader->recv, undef, 'clean EOF';
            $reader->close;
        }
    };
}

sub run_calls {
    my ($class) = @_;
    my $fn = $class->new(
        min_workers => 1, max_workers => 1,
        code => sub {
            die ["refused\n", 'sale', 101] if $_[0] eq 'fail';
            die "plain error\n" if $_[0] eq 'die';
            return @_;
        },
    );
    my $async = $class eq 'IO::Async::Function';
    if ($async) { $loop->add($fn) }
    else        { $fn->start->get }
    my @events;
    my @work;
    for my $entry (['first',0], ['low',-1], ['second',0], ['die',2], ['fail',1], ['last',0]) {
        my ($arg, $priority) = @$entry;
        push @work, $fn->call(
            args => [$arg, 0, undef], priority => $priority,
            on_result => sub { push @events, [@_] },
        );
    }
    my @results;
    for (@work) {
        $_->await;
        push @results, [$_->is_done ? $_->get : $_->failure];
    }
    $fn->stop->get;
    $loop->remove($fn) if $async;
    return { callbacks => \@events, results => \@results };
}

sub run_routine {
    my ($class, $throw) = @_;
    my @events;
    my $r = $class->new(
        code => sub { die "failed\n" if $throw; return @_ ? 99 : 23 },
        on_finish => sub { push @events, [finish => $_[1]] },
        on_return => sub { push @events, [return => $_[1]] },
        on_die => sub { push @events, [die => $_[1]] },
    );
    my $async = $class eq 'IO::Async::Routine';
    $loop->add($r) if $async;
    my $exit = $r->result_future->await;
    my @result = $exit->is_failed ? ($exit->failure)[0,1] : $exit->get;
    if ($async) { $loop->remove($r) if $r->loop }
    else        { $r->stop->await->failure }
    return [\@events, \@result];
}

for my $throw (0,1) {
    my $upstream = run_routine('IO::Async::Routine', $throw);
    is run_routine('Future::IO::Routine', $throw), $upstream,
        $throw ? 'exception callback and failure' : 'no channels, callback order and return code';
}

sub defaults {
    my ($class) = @_;
    my $fn = $class->new(code => sub { return @_ });
    my $async = $class eq 'IO::Async::Function';
    if ($async) { $loop->add($fn) }
    else        { $fn->start->get }
    my $initial = $fn->workers;
    my @jobs = map { $fn->call(args => [$_]) } 1..9;
    my $busy = $fn->workers_busy;
    $_->get for @jobs;
    $fn->stop->get;
    $loop->remove($fn) if $async;
    return [$initial, $busy];
}

is defaults('Future::IO::Function'), defaults('IO::Async::Function'), 'same default worker limits';
my $upstream = run_calls('IO::Async::Function');
is run_calls('Future::IO::Function'), $upstream, 'same priority, callback and Future outcomes';
done_testing;
