package Future::IO::Function;

use v5.26;
use strict;
use warnings;
use namespace::autoclean;
use Carp qw(croak);
use Future 0.52;
use Future::AsyncAwait;
use Future::Selector 0.05;
use Future::IO 0.23;
use Future::IO::Channel 0.002000;
use Future::IO::Routine 0.002000;
use Scalar::Util qw(blessed looks_like_number weaken);
use List::Util qw(first);
use Struct::Dumb qw(struct);
use Future::IO::Function::_Worker ();

our $VERSION = '0.002000';

sub _check_bounds {
    my ($min, $max, $timeout) = @_;
    croak 'Expected a nonnegative integer for min_workers'
        unless defined $min && !ref $min && $min =~ /\A(?:0|[1-9][0-9]*)\z/;
    croak 'Expected a positive integer for max_workers'
        unless defined $max && !ref $max && $max =~ /\A[1-9][0-9]*\z/;
    croak 'max_workers cannot be less than min_workers' if $max < $min;
    croak 'Expected a nonnegative finite number for idle_timeout'
        if defined $timeout && (!_finite_number($timeout) || $timeout < 0);
}

my @settings = qw(min_workers max_workers idle_timeout exit_on_die max_worker_calls);
my @worker_settings = qw(code init_code module func init_func setup);

sub _worker_settings {
    my ($current, %changes) = @_;
    my ($init_code, $description) = @$current{qw(init_code description)};
    my %launch = %{ $current->{launch} };
    # Remove the previous form before merging. Mixed keys supplied in
    # the same change still reach Routine and are rejected.
    if (exists $changes{code}) {
        delete @launch{qw(module func)};
        undef $description;
    }
    if (exists $changes{module} || exists $changes{func}) {
        delete $launch{code};
        undef $init_code;
    }
    for my $key (qw(code module func setup)) {
        $launch{$key} = $changes{$key} if exists $changes{$key};
    }
    my $launch = Future::IO::Routine->_validate_launch(%launch);
    if ($launch->{code}) {
        croak 'Cannot use init_func with code' if exists $changes{init_func};
        $init_code = $changes{init_code} if exists $changes{init_code};
        croak 'Expected init_code => CODE' if defined $init_code && ref $init_code ne 'CODE';
    }
    else {
        croak 'Cannot use init_code with module and func' if exists $changes{init_code};
        if (!$description || grep { exists $changes{$_} } qw(module func init_func)) {
            my @init;
            if (exists $changes{init_func}) {
                my $init = $changes{init_func};
                @init = ref $init eq 'ARRAY' && !blessed($init) ? @$init : ($init);
                croak 'Expected init_func to be a bare name or [name, arguments]'
                    unless defined $init[0] && !ref $init[0] && $init[0] =~ /\A[A-Za-z_][A-Za-z_0-9]*\z/;
            }
            # Reentrant changes will fail with busy. Check the option
            # shapes first, but never run nested freeze or thaw hooks.
            return if ($current->{validation_depth} // 0) > 1;
            if (!exists $changes{init_func} && $description) {
                my $previous = $current->{encoder}->_decode($description);
                @init = splice @$previous, 2;
            }
            $description = $current->{encoder}->encode([@$launch{qw(module func)}, @init]);
        }
    }
    return (launch => $launch, init_code => $init_code, description => $description);
}

sub _settings {
    my ($current, %changes) = @_;
    my %worker;
    for my $key (@worker_settings) {
        $worker{$key} = delete $changes{$key} if exists $changes{$key};
    }
    my %args = (min_workers => 1, max_workers => 8, exit_on_die => 0,
        (map { exists $current->{$_} ? ($_ => $current->{$_}) : () } @settings),
        %changes);
    my %unknown = %args;
    delete @unknown{@settings};
    croak 'Unknown options: ' . join(', ', sort keys %unknown) if keys %unknown;

    my $exit_on_die = $args{exit_on_die};
    croak 'Expected a boolean for exit_on_die'
        unless defined $exit_on_die && !ref $exit_on_die && $exit_on_die =~ /\A[01]?\z/;
    _check_bounds(@args{qw(min_workers max_workers idle_timeout)});
    if (exists $args{max_worker_calls}) {
        my $limit = $args{max_worker_calls};
        croak 'Expected a positive integer for max_worker_calls'
            unless defined $limit && !ref $limit && $limit =~ /\A[1-9][0-9]*\z/;
    }
    # Scheduling changes reuse the entire validated launch, including
    # the one prepared description and the original initializer snapshot.
    return \%args if !keys(%worker) && blessed($current);
    return { %args, _worker_settings($current, %worker) };
}

sub new {
    my $class = shift;
    croak 'Expected option pairs' if @_ % 2;
    my %args = @_;
    my $max_pending = delete $args{max_pending};
    croak 'Expected a positive integer for max_pending'
        if defined $max_pending && (ref $max_pending || $max_pending !~ /\A[1-9][0-9]*\z/);
    my %launch;
    for my $key (qw(model keep_fds)) {
        $launch{$key} = delete $args{$key} if exists $args{$key};
    }
    my %options;
    for my $key (qw(codec max_frame_size)) {
        $options{$key} = delete $args{$key} if exists $args{$key};
    }

    my $encoder = Future::IO::Channel->new(%options);
    my $settings = _settings({ encoder => $encoder, launch => \%launch }, %args);
    return bless {
        %$settings,
        encoder     => $encoder,
        channel_options => \%options,
        workers     => {},
        suspended   => 0,
        queue       => [],
        max_pending => $max_pending,
        generation  => 0,
        owner       => $$,
    }, $class;
}

sub call_once {
    my $class = shift;
    croak 'Expected call_once to return a Future' unless defined wantarray;
    croak 'Expected option pairs' if @_ % 2;
    my %params = @_;
    my $args = exists $params{args} ? delete $params{args} : [];
    my $pool = $class->new(%params, max_workers => 1);
    my $call = $pool->call(args => $args);

    # stop drains the call. Give the caller a separate observer so cancelling
    # it cannot interrupt collection or hide a late failure.
    my $stop = $pool->stop;
    my $result = $stop->new;
    $stop->on_ready(sub {
        my ($cleanup) = @_;
        warn 'Worker call also failed: ' . $call->failure . "\n"
            if $cleanup->is_failed && $call->is_failed;
        my $outcome = $cleanup->is_failed ? $cleanup : $call;
        if ($result->is_cancelled) {
            warn 'Abandoned worker call failed: ' . $outcome->failure . "\n" if $outcome->is_failed;
            return;
        }
        $outcome->on_ready($result);
    });
    return $result;
}

# Cache one backend per active pool. Construction and configuration can
# run before the application selects a Future::IO implementation.
sub _new_future {
    my ($self) = @_;
    my $backend = $self->{backend} //= Future::IO::Routine->_new_backend;
    return $backend->future;
}

sub codec        { $_[0]->{encoder}->codec }
sub workers      { scalar keys %{ $_[0]->{workers} } }
sub workers_busy { scalar grep { $_->{busy} } values %{ $_[0]->{workers} } }
sub _idle        { !$_[0]{busy} && !$_[0]{closing} && !$_[0]{configuring} }
sub workers_idle { scalar grep { _idle($_) } values %{ $_[0]->{workers} } }
sub pending      { scalar @{ $_[0]->{queue} } }
sub _full        { defined $_[0]->{max_pending} && $_[0]->pending >= $_[0]->{max_pending} }

sub when_writable {
    my ($self) = @_;
    croak 'Cannot use an inherited worker pool' if $$ != $self->{owner};
    return Future->fail('Function has stopped', 'stopped') if $self->{stop};
    return Future->done unless $self->_full;
    return $self->_observe('writable');
}

sub _idle_slots {
    my ($self) = @_;
    return sort { $a->{id} <=> $b->{id} } grep { _idle($_) } values %{ $self->{workers} };
}

# BEGIN port of IO-Async 0.805 lib/IO/Async/Function.pm
#  2026-12-21  Dispatch calls through a Future::IO::Routine worker pool.
#  You may distribute under the terms of either the GNU General Public License
#  or the Artistic License (the same terms as Perl itself)
#
#  (C) Paul Evans, 2011-2024 -- leonerd@leonerd.org.uk

struct Pending => [qw( priority f generation request )];

sub call
{
   my $self = shift;
   croak 'Cannot use an inherited worker pool' if $$ != $self->{owner};
   croak 'Expected named call parameters' if @_ % 2;
   my %params = @_;

   my $args = delete $params{args};
   ref $args eq "ARRAY" or croak "Expected 'args' to be an array";

   my ( $on_done, $on_fail );
   if( defined $params{on_result} ) {
      my $on_result = delete $params{on_result};
      ref $on_result eq "CODE" or croak "Expected 'on_result' to be a reference";

      $on_done = sub {
         $on_result->( return => @_ );
      };
      $on_fail = sub {
         my ( $err, @values ) = @_;
         $on_result->( error => @values );
      };
   }
   elsif( defined $params{on_return} and defined $params{on_error} ) {
      my $on_return = delete $params{on_return};
      ref $on_return eq "CODE" or croak "Expected 'on_return' to be a reference";
      my $on_error  = delete $params{on_error};
      ref $on_error eq "CODE" or croak "Expected 'on_error' to be a reference";

      $on_done = $on_return;
      $on_fail = $on_error;
   }
   elsif( !defined wantarray ) {
      croak "Expected either 'on_result' or 'on_return' and 'on_error' keys, or to return a Future";
   }

   my $priority = exists $params{priority} ? delete $params{priority} : 0;
   croak 'Unknown call options: ' . join(', ', sort keys %params) if keys %params;
   croak 'Expected a finite number for priority' unless _finite_number($priority);

   # A reservation owns the Future until selection, including void calls.
   my $future = $self->_submit($priority, $args);
   $future->on_done( $on_done ) if $on_done;
   $future->on_fail( $on_fail ) if $on_fail;
   return $future if defined wantarray;
   return;
}
# Keep the two generations separated when restarting. Within each,
# use the same insertion rule as IO::Async::Function::call.
sub _enqueue
{
   my ( $self, $priority, $future ) = @_;
   my $queue = $self->{queue};
   my $generation = $self->{generation} + ($self->{next_config} ? 1 : 0);
   my $next = Pending( $priority, $future, $generation, undef );

   if( $priority ) {
      my $idx = first {
         $queue->[$_]->generation == $generation && $queue->[$_]->priority < $priority
      } 0 .. $#$queue;
      splice @$queue, $idx // scalar @$queue, 0, ( $next );
   }
   else {
      push @$queue, $next;
   }
   return $next;
}
# END port of IO::Async::Function::call

sub _finite_number {
    return !ref $_[0] && looks_like_number($_[0]) && abs($_[0]) < 'Inf';
}

sub _submit {
    my ($self, $priority, $args) = @_;
    return Future->fail('Function has stopped', 'stopped') if $self->{stop};
    return Future->fail('Function queue is full', 'overloaded', $self->{max_pending})
        if $self->_full;
    my $future = eval { $self->_new_future };
    return Future->fail("Worker backend unavailable: $@", 'worker') unless $future;

    my $entry = $self->_enqueue($priority, $future);
    {
        # A freeze hook may insert a higher priority ahead of this entry.
        # Hold all dispatch until the outermost preparation returns.
        local $self->{dispatching} = 1;
        $entry->request = eval { $self->{encoder}->encode($args) };
    }
    # A hook may have caused a fatal cleanup that settled this reservation.
    if ($future->is_ready) {
        $self->_dispatch;
        return $future;
    }
    unless (defined $entry->request) {
        my $error = $@;
        $self->_dequeue($future);
        $future->fail("Cannot encode arguments: $error", 'encode');
        $self->_dispatch;
        return $future;
    }

    # A queued call may be waiting solely on a background replacement.
    # Its cancellation callback holds the pool until withdrawal or
    # settlement. Once assigned, the exchange also owns the pool.
    $future->on_cancel(sub {
        $self->_dequeue($_[0]);
    });
    $self->_renew_demand;
    if (!$self->{active} && !$self->{stop}) {
        $self->{active} = 1;
        $self->_begin_start($future->new) if $self->{min_workers};
    }
    $self->_dispatch;
    return $future;
}

sub _dequeue {
    my ($self, $future) = @_;
    my $queue = $self->{queue};
    my $size = @$queue;
    @$queue = grep { $_->f != $future } @$queue;
    $self->_notify('writable') if @$queue < $size;
}

# One source retains the pool through a lifecycle operation.
sub _begin {
    my ($self, $name, $source) = @_;
    $self->{$name} = $source;
    $self->{observers}{$name} = {};
    $source->on_ready(sub { $self->_notify($name, $_[0]) });
}

sub _notify {
    my ($self, $name, $ready) = @_;
    # Detach before callbacks, which may start another wait of this kind.
    my $waiters = delete $self->{observers}{$name} or return;
    # A writable callback can release another reservation and then stop
    # the pool. Keep every group in delivery reachable until it unwinds.
    my $outer = $self->{waking};
    local $self->{waking} = { waiters => $waiters, outer => $outer }
        unless $ready || $self->{stop};
    $self->_deliver($waiters, $ready);
}

sub _deliver {
    my ($self, $waiters, $ready) = @_;
    return unless keys %$waiters;
    # Capacity waits share no source. Withdrawal can run inside stop.
    $ready //= $self->{stop} ? Future->fail('Function has stopped', 'stopped') : Future->done;
    for my $id (sort { $a <=> $b } keys %$waiters) {
        # An earlier callback may have cancelled this waiter.
        my $observer = delete $waiters->{$id} or next;
        $ready->on_ready($observer);
    }
}

sub _observe {
    my ($self, $name) = @_;
    my $source = $self->{$name};
    # Only queued work owns the pool during a capacity wait. There is
    # no separate writable operation or source retaining the owner.
    my $observer = $name eq 'writable' ? $self->_new_future : $source->new;
    if ($source && $source->is_ready) {
        $source->on_ready($observer);
        return $observer;
    }
    my $waiters = $self->{observers}{$name} //= {};
    my $id = ++$self->{next_waiter};
    $waiters->{$id} = $observer;
    $observer->on_cancel(sub { delete $waiters->{$id} });
    return $observer;
}

sub start {
    my ($self) = @_;
    croak 'Cannot use an inherited worker pool' if $$ != $self->{owner};
    return Future->fail('Function has stopped', 'stopped') if $self->{stop};
    for my $name (qw(restart resize start)) {
        return $self->_observe($name) if $self->{$name};
    }
    my $source = eval { $self->_new_future };
    return Future->fail("Worker backend unavailable: $@", 'worker') unless $source;
    $self->{active} = 1;
    $self->_begin_start($source);
    my $observer = $self->_observe('start');
    $self->_dispatch;
    return $observer;
}

sub restart {
    my ($self) = @_;
    croak 'Cannot use an inherited worker pool' if $$ != $self->{owner};
    return Future->fail('Function has stopped', 'stopped') if $self->{stop};
    return Future->fail('Function is resizing', 'busy') if $self->{resize};
    return $self->_observe('restart') if $self->{restart};
    return $self->_change('restart', {});
}

sub configure {
    my $self = shift;
    croak 'Cannot use an inherited worker pool' if $$ != $self->{owner};
    croak 'Expected option pairs' if @_ % 2;
    my %changes = @_;
    # An initializer's codec hooks may reenter before the validated
    # settings have been installed. Reject changes to that same snapshot.
    my $settings = do {
        local $self->{validation_depth} = ($self->{validation_depth} // 0) + 1;
        _settings($self, %changes);
    };
    return Future->fail('Function has stopped', 'stopped') if $self->{stop};
    return Future->done unless keys %changes;
    return Future->fail('Function configuration in progress', 'busy')
        if $self->{validation_depth} || $self->{start} || $self->{restart} || $self->{resize};
    unless ($self->{active} || @{ $self->{queue} }) {
        @$self{keys %$settings} = values %$settings;
        return Future->done;
    }
    my $restart = grep { exists $changes{$_} } @worker_settings;
    return $self->_change('restart', $settings) if $restart;
    my $retune = grep { exists $changes{$_} } qw(min_workers max_workers idle_timeout);
    return $self->_change('resize', $settings, $retune);
}

sub _change {
    my ($self, $name, $settings, $retune) = @_;
    my $source = eval { $self->_new_future };
    return Future->fail("Worker backend unavailable: $@", 'worker') unless $source;
    $self->_begin($name, $source);
    my $observer = $self->_observe($name);
    $self->{active} = 1;
    if ($name eq 'restart') {
        $self->{next_config} = $settings;
    }
    else {
        # Wait only for retirements caused by this change. Calls assigned
        # later may hit the new limit while an older worker is closing.
        my $limit = $settings->{max_worker_calls};
        if ($limit && (!$self->{max_worker_calls} || $limit < $self->{max_worker_calls})) {
            for my $slot (values %{ $self->{workers} }) {
                $slot->{retire} = 1 if !$slot->{closing} && $slot->{calls} >= $limit;
            }
        }
        my $old_min = $self->{min_workers};
        @$self{keys %$settings} = values %$settings;
        $self->_renew_demand if $self->{min_workers} > $old_min;
        $self->_trim_suspensions if $self->{min_workers} < $old_min;
    }
    $self->_cancel_idle if $name eq 'restart' || $retune;
    $self->_dispatch;
    return $observer;
}

sub _begin_start {
    my ($self, $source) = @_;
    $self->_begin('start', $source);
    $self->_warm_for('start');
}

sub _warm_for {
    my ($self, $name) = @_;
    # Only this launch pass can add slots until startup finishes.
    $self->{warming} = $name;
    $self->{start_id} = $self->{next_id} // 0;
    # A resize may just be waiting on a replacement's configuration.
    # Keep suspensions for other vacancies until renewed demand.
    $self->_renew_demand unless $name eq 'resize';
}

sub _finish {
    my ($self, $name, @failure) = @_;
    my $source = delete $self->{$name};
    my $unattended = !keys %{ $self->{observers}{$name} };
    @failure ? $source->fail(@failure) : $source->done;
    warn "$failure[0]\n" if $unattended && @failure && !$self->{stop};
}

sub _warm {
    my ($self) = @_;
    my $workers = $self->{workers};
    while (!$self->{stop} && !$self->{start_error} &&
            $self->_vacancies($self->{warming} eq 'resize') > $self->{suspended}) {
        return if $self->workers >= $self->{max_workers};
        my ($slot, $error) = $self->_launch;
        next if $slot && !$slot->{closing};
        $self->{start_error} //= $error // 'Worker exited during startup';
    }

    my @failure;
    if ($self->{stop} && !$self->{fatal}) {
        @failure = ('Function has stopped', 'stopped');
    }
    elsif ($self->{start_error} || $self->{fatal}) {
        # Roll back only the additions and wait for every registered PID.
        for my $id (keys %$workers) {
            next if $id <= $self->{start_id};
            # Stop can settle the start observer before rollback finishes.
            $workers->{$id}{failed_launch} = 1;
            next if $workers->{$id}{configuring};
            $self->_close($workers->{$id});
        }
        return if grep { $_ > $self->{start_id} } keys %$workers;
        $self->{suspended} = $self->{min_workers} - $self->workers_idle - $self->workers_busy;
        @failure = $self->{fatal} ? @{ $self->{cleanup_failure} }
                                  : ($self->{start_error}, 'worker');
    }
    elsif (grep { $_->{configuring} } values %$workers) {
        return;
    }

    delete @$self{qw(start_error start_id)};
    my $name = delete $self->{warming};
    if ($name eq 'start' && @failure && $self->{restart} && !$self->{stop}) {
        # The initial launch failed. Release both sets of calls to demand.
        delete $self->{next_config};
        ++$self->{generation};
        $self->_finish('start', @failure);
        return $self->_finish('restart', @failure);
    }
    # Successful restart observers run after the first dispatch pass.
    return if $name eq 'restart' && !@failure;
    $self->_finish($name, @failure);
}

sub stop {
    my ($self) = @_;
    croak 'Cannot use an inherited worker pool' if $$ != $self->{owner};
    unless ($self->{stop}) {
        my $source = $self->workers || @{ $self->{queue} } || $self->{warming}
            ? $self->_new_future : Future->new;
        $self->_begin('stop', $source);
        for (my $group = $self->{waking}; $group; $group = $group->{outer}) {
            $self->_deliver($group->{waiters});
        }
        $self->_notify($_) for qw(assigning writable);
        $self->_cancel_idle;
        $self->_dispatch;
    }
    return $self->_observe('stop');
}

sub _dispatch {
    my ($self) = @_;
    # Completion, cancellation and even a launch can run user callbacks.
    return $self->{redispatch} = 1 if $self->{dispatching};
    local $self->{dispatching} = 1;
    do {
        delete $self->{redispatch};
        $self->_dispatch_pass;
    } while ($self->{redispatch});
}

sub _dispatch_pass {
    my ($self) = @_;
    $self->_abort if $self->{next_config} && $self->{cleanup_failure} && !$self->{fatal};
    $self->_resize if $self->{resize} && !$self->{warming};
    $self->_warm if $self->{warming};
    return if $self->{warming};

    if ($self->{stop}) {
        for my $name (qw(restart resize)) {
            next unless $self->{$name};
            $self->_finish($name, $self->{fatal} ? @{ $self->{cleanup_failure} }
                                                 : ('Function has stopped', 'stopped'));
        }
    }
    $self->_dispatch_pending;
    return if $self->{redispatch};
    $self->_finish('restart') if $self->{restart} && !$self->{next_config};
    return if $self->_has_current_calls || $self->{warming} || $self->{resize};

    unless ($self->{stop} || $self->{next_config}) {
        $self->_refill if $self->{active};
        $self->_arm_idle unless $self->{redispatch};
        return;
    }
    for my $slot (values %{ $self->{workers} }) {
        $self->_close($slot) if _idle($slot);
    }
    return if $self->workers;

    # Even after stop, accepted calls on the far side need the new settings.
    if (my $settings = delete $self->{next_config}) {
        @$self{keys %$settings} = values %$settings;
        ++$self->{generation};
        $self->_warm_for('restart') unless $self->{stop};
        return $self->{redispatch} = 1;
    }
    return if $self->{stop}->is_ready;
    my $failure = delete $self->{cleanup_failure};
    $failure ? $self->{stop}->fail(@$failure) : $self->{stop}->done;
}

# Discount scheduled retirements only when deciding who else to close.
# Launch capacity still counts every registered worker until collection.
sub _surplus {
    my ($self) = @_;
    return 0 if $self->workers <= $self->{max_workers};
    my $remaining = grep { !$_->{closing} && !$_->{retire} && !$_->{last_call} }
        values %{ $self->{workers} };
    return $remaining > $self->{max_workers} ? $remaining - $self->{max_workers} : 0;
}

sub _resize {
    my ($self) = @_;
    for my $slot (values %{ $self->{workers} }) {
        $self->_close($slot) if $slot->{retire} && _idle($slot);
    }
    my @idle = $self->_idle_slots;
    my $surplus = $self->_surplus;
    while (@idle && $surplus > 0) {
        $self->_close(pop @idle);
        --$surplus;
    }
    # Busy workers finish their current assignment before retirement.
    return if $self->{stop} || $self->workers > $self->{max_workers};
    return if grep { $_->{retire} } values %{ $self->{workers} };
    my $live = $self->workers_busy + $self->workers_idle;
    my $pending = keys %{ $self->{pending_suspensions} };
    return $self->_finish('resize') if $live + $self->{suspended} + $pending >= $self->{min_workers};
    $self->_warm_for('resize');
}

sub _has_current_calls {
    my ($self) = @_;
    my $head = $self->{queue}[0];
    return $head && $head->generation <= $self->{generation};
}

sub _dispatch_pending {
    my ($self) = @_;
    my $queue = $self->{queue};
    while ($self->_has_current_calls && !$self->{warming} && !$self->{redispatch}) {
        my ($slot) = $self->_idle_slots;
        last if !$slot && $self->workers >= $self->{max_workers};
        my $next = shift @$queue;
        my ($future, $packet) = ($next->f, $next->request);
        # Another cancellation callback can reenter before _dequeue.
        if ($future->is_cancelled) {
            $self->_notify('writable');
            next;
        }
        # Launch can refill the queue or stop the pool. Separate the
        # current waiters now, but finish the assignment before waking them.
        my $waiting = $self->{max_pending} && delete $self->{observers}{writable};
        $self->{observers}{assigning} = $waiting if $waiting;
        my ($exit_on_die, $limit) = @$self{qw(exit_on_die max_worker_calls)};
        if ($slot) {
            $slot->{busy} = $future;
        }
        else {
            my $error;
            # Suspensions belong to missing slots, even when several
            # queued calls try to fill the same vacancy.
            my $missing = $self->{min_workers} - $self->workers;
            ($slot, $error) = $self->_launch($future);
            unless ($slot) {
                ++$self->{suspended} if $self->{suspended} < $missing;
                $self->_notify('assigning') if $waiting;
                $future->fail($error, 'worker');
                next;
            }
            --$self->{suspended} if $missing > 0 && $self->{suspended};
        }
        $slot->{calls}++;
        $slot->{exit_on_die} = $exit_on_die;
        $slot->{last_call} = $limit && $slot->{calls} >= $limit;
        $self->_cancel_idle if $self->{idle_timer} && !$self->workers_idle;
        $self->_notify('assigning') if $waiting;
        my $exchange = $slot->{routine}->call($packet, delete $slot->{configuring});
        $self->_watch('_complete', $slot, $exchange);
    }
}

# A pool can sit empty between calls. Select only while an exchange or
# cleanup is pending. wait_all makes each item successful even when a
# component fails, so the handler can report it to the right caller.
sub _watch {
    my ($self, $method, $context, @inputs) = @_;
    my $selector = $self->{selector} //= Future::Selector->new;
    my $first = !$self->{pending_tasks}++;
    $selector->add(data => [$method, $context], f => Future->wait_all(@inputs));
    $self->_select_next if $first;
}

sub _select_next {
    my ($self) = @_;
    my $next = $self->{selection} = $self->{selector}->select;
    $next->on_done(sub {
        my @ready = @_;
        # The single outstanding selection keeps the pool alive even if
        # every assigned caller cancels. Release it before invoking user
        # code, which can submit more work, cancel, stop or throw.
        delete $self->{selection};
        $self->{pending_tasks} -= @ready / 2;
        $self->_select_next if $self->{pending_tasks};
        while (@ready) {
            my ($action, $joined) = splice @ready, 0, 2;
            my ($method, $context) = @$action;
            $self->$method($context, $joined->get);
        }
    });
}

# A worker awaiting its configuration write still has a place at the
# minimum. A closing worker occupies launch capacity only until collected.
sub _vacancies {
    my ($self, $reserve_pending) = @_;
    # A resize also honors suspensions still awaiting collection.
    my $taken = grep { !$_->{closing} } values %{ $self->{workers} };
    $taken += keys %{ $self->{pending_suspensions} } if $reserve_pending;
    return $taken < $self->{min_workers} ? $self->{min_workers} - $taken : 0;
}

sub _renew_demand {
    my ($self) = @_;
    $self->{suspended} = 0;
    delete $self->{pending_suspensions};
}

sub _trim_suspensions {
    my ($self) = @_;
    my $missing = $self->_vacancies;
    $self->{suspended} = $missing if $self->{suspended} > $missing;
    # A failed replacement may have exited but not finished cleanup.
    # Its pending suspension also belongs to the old minimum.
    my $left = $missing - $self->{suspended};
    for my $id (keys %{ $self->{pending_suspensions} }) {
        delete $self->{pending_suspensions}{$id} unless $left-- > 0;
    }
}

# An unattended launch gets one attempt per missing slot. A submission
# or a new explicit start gives suspended slots another chance.
sub _refill {
    my ($self) = @_;
    while (!$self->{stop} && !$self->{warming} && !$self->{next_config} && !$self->{resize} &&
            !@{ $self->{queue} } &&
            $self->workers + $self->{suspended} < $self->{min_workers}) {
        my ($slot, $error) = $self->_launch(undef, 1);
        next if $slot;
        ++$self->{suspended};
        warn "$error\n";
    }
}

sub _launch {
    my ($self, @args) = @_;
    my $slot = eval { $self->_spawn(@args) };
    return ($slot) if $slot;
    my $error = $@;
    if (ref($error) eq 'Future::IO::Routine::LaunchError') {
        # Charge an already registered PID before any failure callback.
        my $id = ++$self->{next_id};
        # The exception owns the wait. Keep it in the slot until the
        # selector collects it, just as a successful slot owns a Routine.
        $self->{workers}{$id} = {
            id => $id, closing => 1, failed_launch => 1, launch_error => $error,
        };
        $self->_watch('_launch_collected', $id, $error->cleanup_future);
    }
    return (undef, "Worker startup failed: $error");
}

sub _launch_collected {
    my ($self, $id, $cleanup) = @_;
    $self->_retired($id, $cleanup->failure);
}

sub _spawn {
    my ($self, $future, $replacement) = @_;
    my $routine = Future::IO::Function::Worker->new(
        %{$self->{launch}}, init_code => $self->{init_code},
        channel_options => $self->{channel_options},
    );

    # Mark the assignment before observing a possibly immediate exit.
    my $id = ++$self->{next_id};
    my $slot = $self->{workers}{$id} = {
        id => $id, routine => $routine, busy => $future, calls => 0,
        replacement => $replacement,
    };
    my $weak = $self;
    weaken($weak);
    if (my $description = $self->{description}) {
        $slot->{configuring} = 1;
        $slot->{configuring} = eval { $routine->send_encoded($description) }
            || Future->fail("Cannot configure worker: $@");
    }
    $slot->{exit} = $routine->result_future;
    $slot->{exit}->on_ready(sub {
        my $pool = $weak or return;
        my $worker = $pool->{workers}{$id} or return;
        $pool->_exited($worker, $_[0]);
    });
    # A demand launch already owns an exchange. An unassigned launch
    # instead rejoins the dispatcher once its write has settled.
    if (!$future && $slot->{configuring}) {
        $slot->{configuring}->on_ready(sub {
            my $pool = $weak or return;
            $pool->_configured($pool->{workers}{$id});
        });
    }
    return $slot;
}

sub _configured {
    my ($self, $slot) = @_;
    my $write = delete $slot->{configuring};
    if (!$write->is_done || $slot->{exit}->is_ready) {
        my $error = $write->is_cancelled ? 'Configuration write cancelled' : scalar $write->failure;
        $self->_startup_loss($slot, $error);
    }
    $self->_dispatch;
}

sub _startup_loss {
    my ($self, $slot, $error) = @_;
    $error //= $slot->{exit}->is_failed ? scalar $slot->{exit}->failure : 'Worker exited during startup';
    $slot->{lost_reply} = $slot->{failed_launch} = 1;
    my $warming = $self->{warming};
    $self->{start_error} //= $error if $warming;
    $self->_close($slot, 1);
    warn "Worker startup failed: $error\n" unless $warming;
}

sub _exited {
    my ($self, $slot, $result) = @_;
    $result->failure if $result->is_failed;
    # The last reply may still be buffered after the child exits.
    return if $slot->{busy} || $slot->{configuring} || $slot->{closing};
    # One addition can disappear while a sibling is still configuring.
    # Abort the same startup pass instead of refilling it indefinitely.
    if ($self->{warming} && $slot->{id} > $self->{start_id}) {
        return $self->_startup_loss($slot);
    }
    $self->_close($slot, 1);
}

sub _complete {
    my ($self, $slot, $exchange) = @_;
    my ($type, @values) = $exchange->is_done
        ? @{ $exchange->get } : ('retire', scalar $exchange->failure, 'worker');

    my $future = delete $slot->{busy};
    # A missing or broken reply already reports the loss on this call.
    $slot->{lost_reply} = 1 unless $exchange->is_done;
    if ($type eq 'retire' || $slot->{exit}->is_ready || $slot->{last_call} ||
            ($type eq 'e' && $slot->{exit_on_die}) || $slot->{retire} || $self->_surplus) {
        # A reaped Routine may finish stop inline. Resume dispatch only
        # after delivering this call, even on the last worker.
        local $self->{dispatching} = 1;
        $self->_close($slot);
    }

    if ($future->is_cancelled) {
        warn "Abandoned worker call failed: $values[0]\n" unless $type eq 'r';
    }
    elsif ($type eq 'r') {
        $future->done(@values);
    }
    else {
        $future->fail(@values);
    }
    $self->_dispatch;
}

sub _close {
    my ($self, $slot, $lost) = @_;
    return if $slot->{closing};
    $slot->{closing} = 1;
    # Only an unexpected loss can suspend refill. A replacement may
    # already be surplus if the minimum fell during its startup write.
    my $id = $slot->{id};
    $self->{pending_suspensions}{$id} = 1 if $lost && $slot->{replacement} && !$slot->{calls}
        && $self->{suspended} < $self->_vacancies;
    # Either observer may fire first. Account for the exit once, after
    # the final exchange and both cleanup notifications have arrived.
    $self->_watch('_closed', $slot, $slot->{exit}, $slot->{routine}->stop);
}

sub _closed {
    my ($self, $slot, $exit, $closed) = @_;
    my @status = $exit->failure;
    my @cleanup = $closed->failure;
    warn "$status[0]\n" if @status && $status[1] eq 'worker' && !$slot->{lost_reply};
    # Routine stop can report a channel failure ahead of lost status.
    # Keep the first cleanup failure, including retirements before stop.
    @cleanup = @status if @status && $status[1] eq 'reap';
    my $report = @cleanup && $cleanup[1] ne 'worker' &&
        (!$slot->{lost_reply} || $cleanup[1] eq 'reap');
    $self->_retired($slot->{id}, $report ? @cleanup : ());
}

sub _retired {
    my ($self, $id, @cleanup) = @_;
    my $slot = delete $self->{workers}{$id};
    if (@cleanup) {
        $cleanup[1] = 'worker';
        $self->{cleanup_failure} //= \@cleanup;
        if ($slot->{failed_launch} || $self->{next_config} || $self->{resize} ||
                ($self->{warming} && $id > $self->{start_id})) {
            $self->_abort;
        }
    }
    ++$self->{suspended} if delete $self->{pending_suspensions}{$id}
        && $self->{suspended} < $self->_vacancies;
    $self->_dispatch;
}

# No replacement is safe when a transition cannot account for collection.
sub _abort {
    my ($self) = @_;
    local $self->{dispatching} = 1;
    $self->{fatal} = 1;
    my @held = splice @{ $self->{queue} };
    $self->stop;
    for my $entry (@held) {
        my $future = $entry->f;
        $future->fail(@{ $self->{cleanup_failure} }) unless $future->is_cancelled;
    }
}

sub _cancel_idle {
    my ($self) = @_;
    my $timer = delete $self->{idle_timer} or return;
    $timer->cancel unless $timer->is_ready;
}

sub _arm_idle {
    my ($self) = @_;
    return if ($self->{idle_timeout} // 0) == 0 || $self->{stop} || $self->{idle_timer}
        || $self->workers_idle <= $self->{min_workers};
    my $timer = eval { Future::IO->sleep($self->{idle_timeout}) };
    unless ($timer) {
        warn "Worker idle timer failed: $@\n";
        return;
    }
    if ($self->{stop} || $self->{next_config} || $self->{resize}) {
        $timer->cancel unless $timer->is_ready;
        return;
    }
    $self->{idle_timer} = $timer;
    my $weak = $self;
    weaken($weak);
    $timer->on_ready(sub {
        my ($ready) = @_;
        my $pool = $weak or return;
        return unless $pool->{idle_timer} && $pool->{idle_timer} == $ready;
        delete $pool->{idle_timer};
        if ($ready->is_failed) {
            warn 'Worker idle timer failed: ' . scalar($ready->failure) . "\n";
            return;
        }
        return if !$ready->is_done || $pool->{stop} || @{ $pool->{queue} };
        my @idle = $pool->_idle_slots;
        return unless @idle && @idle + $pool->workers_busy > $pool->{min_workers};
        $pool->_close($idle[-1]);
        $pool->_dispatch;
    });
}

sub DESTROY {
    my ($self) = @_;
    return if ${^GLOBAL_PHASE} eq 'DESTRUCT' || $self->{owner} != $$;
    $self->_cancel_idle;
}

# BEGIN port of IO-Async 0.805 lib/IO/Async/Function.pm, Worker
package Future::IO::Function::Worker;

use parent 'Future::IO::Routine';
use Future::AsyncAwait;

sub new {
    my $class = shift;
    my %params = @_;
    my $options = delete $params{channel_options};
    my $arg_channel = Future::IO::Channel->new(%$options);
    my $ret_channel = Future::IO::Channel->new(%$options);
    my $init_code = delete $params{init_code};

    if (defined(my $code = $params{code})) {
        $params{code} = sub {
            if (defined $init_code && !eval { $init_code->(); 1 }) {
                return Future::IO::Function::_Worker::init_failed($arg_channel, $ret_channel, "$@");
            }
            Future::IO::Function::_Worker::runloop($code, $arg_channel, $ret_channel);
            return 0;
        };
    }
    else {
        $params{module} = 'Future::IO::Function::_Worker';
        $params{func} = 'run_worker';
    }
    my $worker = $class->SUPER::new(
        %params,
        channels_in  => [$arg_channel],
        channels_out => [$ret_channel],
    );
    $worker->{arg_channel} = $arg_channel;
    $worker->{ret_channel} = $ret_channel;
    return $worker;
}

# An ordinary Routine returns the exit code. A Function worker has only
# one successful termination, after its request channel closes.
sub result_future {
    my ($worker) = @_;
    my $pid = substr($worker->id, 1);
    return $worker->SUPER::result_future->then(sub {
        my ($code) = @_;
        return Future->done unless $code;
        return Future->fail("Worker $pid exited with code $code", 'worker', $pid, $code << 8, undef);
    });
}

sub send_encoded { $_[0]->{arg_channel}->send_encoded($_[1]) }
sub recv         { $_[0]->{ret_channel}->recv }

async sub call {
    my ($worker, $packet, $write) = @_;
    await $write if $write;
    await $worker->send_encoded($packet);
    my $read = $worker->recv;
    # Defer a buffered reply for one turn when possible. Failure or
    # cancellation of the timer cannot change the receive outcome.
    if ($read->is_ready) {
        my $turn = eval { Future::IO->sleep(0) };
        if ($turn) {
            await Future->wait_all($turn);
            $turn->failure if $turn->is_failed;
        }
    }
    my $reply = await $read;
    die "Worker closed before replying\n" unless defined $reply;
    die "Invalid worker reply\n" unless _valid_reply($reply);
    return $reply;
}

sub _valid_reply {
    my ($reply) = @_;
    return 0 unless ref($reply) eq 'ARRAY';
    my ($type, $message, $category) = @$reply[0, 1, 2];
    return 0 unless defined $type && !ref $type;
    return 1 if $type eq 'r';
    # A thrown tuple can use any category, including 'encode' or 'init'.
    return 0 unless $message;
    return 1 if $type eq 'e';
    return 0 unless @$reply == 3 && !ref $message && defined $category && !ref $category;
    return ($type eq 'retire' && $category eq 'init') ||
           ($type eq 'fail' && $category eq 'encode');
}

# END port of IO::Async::Function::Worker

1;

__END__

=encoding UTF-8

=head1 NAME

Future::IO::Function - Run blocking Perl functions in workers with Future::IO

=head1 SYNOPSIS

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

=head1 DESCRIPTION

A C<Future::IO::Function> runs a Perl function in a pool of child
processes. Use it for work that would otherwise hold up the event
loop, such as a long calculation or a call to a blocking library.

For a single invocation, L</call_once> runs the function in a fresh child
and collects it before returning the result.

For repeated work, create the Function once. Each L</call> returns a new
L<Future> for one invocation. In the L</SYNOPSIS>, C<$size> represents the operation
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

Each worker is a L<Future::IO::Routine> with two L<Future::IO::Channel>
objects, one for arguments and one for replies. A L<Future::Selector>
watches the workers' calls and cleanup. Use a Routine directly
if you need to send progress reports or exchange several messages
during a single operation.

This is an attempt to make a L<Future::IO> version of
L<IO::Async::Function>, for better or worse.

=head2 Requirements

C<Future::IO::Function> requires B<Perl 5.26> or later on a POSIX
system with C<fork>. Install L<Future::IO::Routine> 0.002000 or later.
The scripts in F<examples/> use Perl 5.40.

Choose a L<Future::IO> implementation before starting the pool or
making a call. The synopsis uses L<Future::IO/load_best_impl>. If your
application already configures Future::IO, omit that call.

The backend must support C<poll>, C<sleep> and C<waitpid> for a specific
PID. Automatic selection does not check for C<waitpid>. If an operation
is missing, C<start> or C<call> fails with C<worker> before launching a
child. Leave collection of worker PIDs to the backend.

=head1 PARAMETERS

Pass the following named parameters to L</new>. Supply either C<code>
or both C<module> and C<func>. See L</configure> for the settings you
can change on an existing pool.

=head2 code => CODE

The function to run in each worker. The worker calls it in list
context with the arguments supplied to L</call>.

    my @result = $code->(@args);

The result list becomes the result of the call's Future.

=head2 init_code => CODE

An optional initializer for C<code>. Each worker calls it once,
without arguments, before waiting for its first request. Use it to
open a database connection or load data the worker will reuse.
Replacement workers run their own initializers.

=head2 module => STRING

The name of a Perl module containing the function. Each worker loads
the module with C<require>. The parent need not load it.

=head2 func => STRING

The bare name of a function in C<module>. The worker looks it up with
C<can> and passes just the arguments from the call. There is no class
argument.

    my $sum = Future::IO::Function->new(
        model  => 'spawn',
        module => 'List::Util',
        func   => 'sum',
    );

    my $total = await $sum->call(args => [10, 20, 30]);
    say $total;     # 60
    await $sum->stop;

=head2 init_func => STRING or ARRAY

An optional initializer in the same module. Give its bare name to
call it without arguments, or an array reference containing the name
followed by its arguments.

    module    => 'MyApp::Reports',
    func      => 'build_report',
    init_func => ['connect', $dsn],

The pool encodes the names and initializer arguments when it accepts
the configuration. It throws if they cannot be encoded or exceed
C<max_frame_size>. If loading the module, finding a function or running
either type of initializer fails, the first call assigned to that
worker fails with C<init> and the worker retires.

=head2 model => STRING

The default C<fork> runs a callback or named function in a copy of the
parent process. C<spawn> runs a named function in a fresh Perl
interpreter. It requires C<module> and C<func> and rejects C<code>,
C<init_code>, C<setup> and C<keep_fds>. Both models require C<fork>.
See L</Process lifetime>.

=head2 min_workers => INT

The minimum number of workers to keep running. Supply a nonnegative
integer. The default is 1. Set it to 0 to start workers only on demand.

=head2 max_workers => INT

The largest number of workers the pool may own. The default is 8.
Supply a positive integer at least as large as C<min_workers>. Set
both limits to the same value for a fixed pool.

The pool uses the idle worker with the lowest ID before starting
another. A retiring worker or a failed launch with a registered PID
counts toward the maximum until collection.

=head2 max_worker_calls => INT

Retire a worker after this many assignments. Supply a positive integer
or omit it for unlimited reuse. Failures and calls cancelled after
assignment count. The named worker's configuration message is separate.

=head2 idle_timeout => NUM

A finite number of seconds. Fractions are allowed. Zero, C<undef> or
omission disables idle retirement. Negative values are invalid.

When more than C<min_workers> workers are idle and no calls are waiting,
the pool starts one timer. Taking the last idle worker cancels it.
On expiry the pool retires at most one idle worker, choosing the
highest ID and respecting the minimum. If the idle count still exceeds
the minimum, a fresh interval starts.

=head2 exit_on_die => BOOL

By default a worker can serve another call after its function throws.
Set this to 1 to retire the worker on an exception, including a
structured application failure. A successful return that cannot be
encoded still allows reuse if the worker sends a short failure reply.

=head2 max_pending => INT

Limit the number of calls waiting for assignment. Supply a positive
integer or use C<undef> for the default unlimited queue. With four
workers and C<< max_pending => 100 >> the pool can hold four assigned
calls plus 100 waiting calls. See L</pending> and L</when_writable>.

Each waiting call holds its encoded arguments in memory. At the default
frame limit, 100 full frames alone occupy about 1.56 GiB. Allow room
for active calls, Perl objects and data held by producers too.

=head2 codec => STRING

C<Sereal> or C<Storable>. The default is Sereal if both
L<Sereal::Encoder> and L<Sereal::Decoder> are available, otherwise
L<Storable>. Explicitly requesting an unavailable codec throws.

=head2 max_frame_size => INT

The size limit in bytes for each encoded request, reply and named
worker description. The default is 16 MiB (16,777,216 bytes), excluding
the four-byte length header. The range is 1 through 4,294,967,295.

=head2 setup => ARRAY

    setup => [env => { LANG => 'C' }, chdir => $workdir],

For C<fork>, supply an array reference of ordered pairs. The pool
copies the steps at validation. Each worker applies them before loading
the named application module or running the initializer or callback.
C<env> replaces the entire environment. C<chdir> changes the working
directory. Other operations throw during validation. A failed step
prevents application code from running and fails an affected call with
C<worker>.

=head2 keep_fds => ARRAY

For C<fork>, an array reference of live filehandles to keep in each
child. The default is an empty list. Numeric descriptors are invalid.
Keep the handles open for subsequent forks, including replacements.

=head1 METHODS

The examples use C<await> from L<Future::AsyncAwait>. At the top level
you can also call C<get> on a Future to wait for its result.

C<start>, C<configure>, C<restart> and C<stop> each return a Future
that succeeds with an empty list. See L</CANCELLATION> for what happens
if you cancel a call or stop waiting for a change to the pool.

=head2 new

    my $function = Future::IO::Function->new(
        code             => \&lookup,
        init_code        => \&connect_to_database,
        min_workers      => 1,
        max_workers      => 4,
        idle_timeout     => 60,
        max_worker_calls => 1000,
        max_pending      => 100,
    );

Checks the L</PARAMETERS> and throws on invalid input. Construction
needs no event loop and starts no workers. The first successfully
encoded call starts the pool. Use L</start> to launch the minimum
in advance.

=head2 call_once

    my $bytes = await Future::IO::Function->call_once(
        code => sub {
            my ($path) = @_;
            my @stat = stat $path or die "stat $path: $!\n";
            return $stat[7];
        },
        args => [$^X],
    );

This class method creates a private pool for one call and starts
L</stop> immediately. The returned Future delivers the result list or
failure after the worker has been collected. If cleanup fails, the
Future reports that failure. If the call also failed, the pool warns
with the original error.

C<args> defaults to C<[]> when omitted. The other options go to L</new>
with C<max_workers> fixed at one. You can supply C<code> or a named
function with C<module> and C<func>. Invalid arguments throw in the
caller. Keep the returned Future or await it directly.

Cancelling the Future stops waiting. The job and child cleanup continue
while the event loop runs. An abandoned failure produces a warning.
If shutdown must wait for the work, keep the original Future and await it.

Each C<call_once> starts its own worker. For repeated or concurrent work,
use one pool and L</call> to reuse workers and bound concurrency.

=head2 call

    my $future = $function->call(args => [$key, \%options]);
    my ($row, $count) = await $future;

Schedules one invocation and returns a Future. The pool assigns the
call to an idle worker or starts another if the limits permit.
Otherwise the call waits for the next free worker.

The Future preserves the entire result list. In particular, C<return>,
C<return undef> and C<return []> give zero values, one undefined value
and one empty array reference respectively. If the function throws,
the Future fails. See L</FAILURES>.

Pass the following named arguments and, optionally, the callbacks
under L</call in void context>. Invalid arguments throw in the caller.

=head3 args => ARRAY

Required. Pass an array reference, including C<[]> for no arguments.
The worker receives the elements in order. The pool encodes them
before C<call> returns, even when all workers are busy. You can change
the original data afterwards without affecting the call.

Pass ordinary Perl data such as numbers, strings, arrays and hashes.
Open files and database connections in the worker. Encoding requests
and decoding replies take time on the parent's event loop.

=head3 priority => NUM

    my $job = $function->call(args => \@args, priority => 10);

A finite number. The default is zero. A nonzero priority puts a call
ahead of the first waiting call with a lower priority. Zero always
appends to the queue, even after a negative priority. Equal priorities
keep submission order. A queued call never interrupts a running one.

=head2 call in void context

If you discard the Future, supply either C<on_result> or both
C<on_return> and C<on_error>. These callbacks run in the parent.
You can also keep the Future when using callbacks.

=head3 on_return => CODE and on_error => CODE

    $function->call(
        args      => [$id],
        on_return => sub { my @values = @_; report_result(@values) },
        on_error  => sub {
            my ($message, $category, @details) = @_;
            warn "$message\n";
        },
    );

C<on_return> receives all the values returned by the function.
C<on_error> receives the full failure list, starting with the message.

=head3 on_result => CODE

One callback handles both outcomes. Its first argument is a tag.

    $on_result->('return', @values);
    $on_result->('error', $category, @details);

The error form omits the message. If the function throws
C<< ["Unknown ticket", "missing", 42] >>, C<on_result> receives
C<< ("error", "missing", 42) >>. Use C<on_error> if you need the text.

=head2 pending

    my $waiting = $function->pending;

Counts calls waiting for a worker, including those still encoding and
those on either side of a restart. Assignment, cancellation or failed
encoding releases a place.

At C<max_pending>, C<call> returns an already failed Future with
C<< ($message, "overloaded", $limit) >> before encoding the arguments
or launching a worker. Priority cannot make room in a full queue.

=head2 when_writable

    await $function->when_writable;
    my $job = $function->call(args => [$date]);

Returns a fresh Future that succeeds with an empty list when the
queue has room. This is immediate for an open, unlimited queue.

A wakeup reserves no space. All current waiters wake when a place
opens, so another producer may take it before you call. Check the
result of every submission.

Keep one outstanding wait per producer. Cancelling a waiter removes
it immediately. The pool holds no arguments for waiting producers.
L</stop> fails outstanding and new waits with C<stopped>.

=head2 start

    await $function->start;

Launches the minimum number of workers. With a zero minimum, C<start>
checks the backend and leaves the pool empty. Repeating C<start> fills
any shortfall. Concurrent starts share one operation. During a resize
or restart, C<start> waits for that change.

C<start> waits for open channels, PID registration and, for named
workers, the initial configuration write. A worker can still be running
its initializer when C<start> succeeds. If initialization fails, the
first call assigned to that worker reports the error.

If a launch fails, the pool collects the workers added by that attempt
and fails C<start> with C<worker>. Existing healthy workers stay
available. Waiting calls can still start workers on demand.

The pool replaces lost workers to maintain the minimum. If a background
replacement fails to launch or exits before handling a call, the pool
waits for another submission or explicit C<start> before trying that
place again. Unattended launch failures produce a warning.

=head2 configure

    await $function->configure(min_workers => 2, max_workers => 8);
    await $function->configure(code => \&new_lookup);

Validates the proposed settings together. Invalid input throws before
anything changes. Before the first start or call, C<configure> simply
stores the new settings. An empty change does nothing.

=over 4

=item Worker bounds and idle timeout

Change C<min_workers>, C<max_workers> and C<idle_timeout> together as
needed. Raising the minimum starts more workers. Lowering the maximum
closes surplus idle workers and lets busy workers finish before retiring.
The Future waits for the launches and retirements required by the change.

=item Retirement policy

C<exit_on_die> and C<max_worker_calls> apply to the next assignment.
A running call keeps its policy. Workers keep their counts and retire
before reuse if already at a new, lower limit.

=item Worker code or setup

Changing C<code>, C<init_code>, C<module>, C<func>, C<init_func> or
C<setup> initiates a L</restart>. All settings in that change take
effect together on the new workers. Switching between a callback and
a named function clears the previous initializer.

=item Fixed settings

Choose C<model>, C<codec>, C<max_frame_size>, C<keep_fds> and
C<max_pending> at construction. Changing them requires a new pool.

=back

A conflicting configuration during startup, restart or resize fails
with C<busy>. A restart during a live resize also fails with C<busy>.
If launching workers with the new settings fails, the Future fails with
C<worker> and those settings stay in force.

=head2 restart

    my $old = $function->call(args => [$id]);
    my $change = $function->restart;
    my $new = $function->call(args => [$id], priority => 10);
    await $change;

Finishes earlier calls with the old workers and settings, including
calls still encoding. Later calls take their snapshots immediately
and wait. Even a higher priority cannot move a call across a restart.

The pool collects the old workers, launches the new minimum and resumes
dispatch. If the minimum is zero, workers start on demand. C<restart>
can finish while a later call is still running.

A new worker starts with its own state. A fork copies the parent at
launch, even if the new worker will finish an older request. Pass
per-call state as arguments.

On a new pool, C<restart> acts like C<start>. Repeated restarts share
the pending change. A restart during initial startup waits for that
startup and shares any failure. If collection fails during the
change, the pool stops accepting work. Waiting calls and the restart
fail with C<worker>. C<stop> reports the cleanup failure too.

=head2 stop

    await $function->stop;

Stops accepting work permanently. New calls, starts, restarts and
configuration changes fail with C<stopped>. A pending change
superseded by C<stop> also fails with C<stopped>.

The pool finishes accepted calls under their respective settings,
even across a restart. It can launch workers to finish that work.
It then closes the channels and waits for every child to exit,
including any child whose launch failed after PID registration.

Repeated calls wait for the same shutdown. Individual call failures
stay on the call Futures. If cleanup fails, for example because the
backend lost a child's exit status, C<stop> fails with C<worker> after
the pool has accounted for all workers.

Await shutdown before stopping the event loop. There is no automatic
kill deadline. A call that never returns can prevent C<stop> from
finishing.

=head2 workers

    my $total = $function->workers;

Counts all worker processes owned by the pool, including workers
starting up or waiting to be reaped.

=head2 workers_busy

    my $busy = $function->workers_busy;

Counts workers with an assigned call. A named worker already assigned
a call counts as busy during the initial configuration write.

=head2 workers_idle

    my $idle = $function->workers_idle;

Counts workers available for another call. A worker starting up without
a call or closing down can be neither busy nor idle, so the two counts
need not add up to C<workers>.

=head2 codec

    my $codec = $function->codec;

Returns the selected codec name, C<Sereal> or C<Storable>.

=head1 EXAMPLES

The following examples use the imports and backend selection from the
L</SYNOPSIS>.

=head2 Making several calls at once

To check several files, replace the single call and C<stop> in the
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

=head2 Returning extra information on failure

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

C<await $future> throws on failure. The method C<< $future->await >>
waits for the Future to become ready and returns the Future itself,
so you can inspect its failure.

=head2 Keeping state in one worker

Set C<< max_workers => 1 >> to send every call to the same worker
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

The parent's C<$count> is still undefined. Worker replacement also
resets the counter. Store any state that must survive a worker exit
outside the worker.

=head2 Running the example scripts

From the distribution root, with Perl 5.40 or later and
Future-IO-Routine installed, run

    perl -Ilib examples/totals.pl
    perl -Ilib examples/ledger.pl

With sibling checkouts you can add C<-I../Future-IO-Routine/lib>
to either command.

F<examples/totals.pl> runs L<List::Util> in a fresh interpreter. A
checkout jumps ahead of a waiting batch. The producer waits for
space before submitting the last batch.

F<examples/ledger.pl> uses L<DBI> and L<DBD::SQLite> to demonstrate a
connection owned by one worker. A duplicate ticket rolls back and the
next sale commits on the same connection.

F<examples/job-server.pl> runs L<Conduit> and two Functions on UV.
One POST queues both calculations. GET shows the clock ticking and
the results arriving. See the script for the C<curl> commands.

    cpanm Conduit Future::IO::Impl::UV
    perl -Ilib examples/job-server.pl

For the totals and ledger examples, set C<PERL_FUTURE_IO_IMPL> to try
a particular backend first.

    PERL_FUTURE_IO_IMPL=UV perl -Ilib examples/totals.pl

=head1 FAILURES

Bad options throw in the parent. A failed call supplies the following
values to C<on_error> or to the caller inspecting the Future.

    my ($message, $category, @details) = $future->failure;

The pool uses these categories for calls. For errors specific to
changes in the pool, see L</configure>, L</restart> and L</stop>.

=over 4

=item error

The function threw an ordinary exception. The worker removes the final
newline from its message. An unblessed array reference supplies its
own failure list. Its first element must be a true value or the call
fails with C<error>. See L</Returning extra information on failure>.

=item init

The worker could not load the application module, find a function or
run the initializer. The first assigned call reports the error and
the worker retires.

=item encode

The pool could not encode a request within C<max_frame_size>, or the
worker could not encode its result or exception. The worker tries to
send a short failure reply. If even that cannot fit, the call fails
with C<worker>.

=item worker

The backend was unavailable, a worker failed to start, a channel
broke or the worker exited without replying. A later call can start
a replacement.

=item overloaded

The queue was full at submission. The first detail is the configured
C<max_pending> limit.

=item stopped

The pool has stopped accepting work. Create another Function to make
more calls.

=back

The pool never retries a lost call. Its side effects may already have
happened. Application exceptions can use any category, including
C<worker> or C<overloaded>. A category alone cannot tell you whether
it is safe to repeat a call.

A complete reply stands even if the worker then dies. An abnormal exit
after a reply or while idle produces one warning with the PID and exit
details. When a lost reply already failed the call, there is no second
exit warning.

=head1 CANCELLATION

Cancelling a queued call removes it. After assignment the worker
continues, even if the caller cancels the Future. The pool reads the
reply before reusing that worker and warns if the abandoned call fails.

Each call to C<start>, C<configure>, C<restart> or C<stop> returns an
independent Future. Cancelling one leaves the operation running.

For a small group sharing a call, keep the original Future and give
each caller C<< $future->without_cancel >>. Cancelling one caller's
Future leaves the call running, but the call can retain that Future
until it settles. Read an already settled result directly. Some versions
of L<Future::XS> can retain observers created after completion.
If callers frequently come and go, attach one completion callback and
remove departing callers from your own list.

=head1 NOTES

=head2 Process lifetime

Create a pool in the process that will submit the calls. Submitting work,
waiting for capacity or managing a pool inherited across a fork throws.
Open a separate database connection in each initializer. Child processes
leave via C<POSIX::_exit>. Finish transactions and flush any buffered
output inside the function.

C<spawn> executes a fresh C<$^X> without a shell. The interpreter
must be able to load both distributions, the application module and
the chosen codec. It receives the string directories from the
parent's C<@INC> in order. Loader hooks stay in the parent. Failure
to start the interpreter or load the worker can fail a call with
C<worker>. There is no fallback to C<fork>.

List any extra handles a forked worker needs in C<keep_fds>. For
example, a callback that reads from a pipe needs the read end.

    my $reader = Future::IO::Function->new(
        keep_fds => [$read],
        code     => sub { read_record($read) },
    );

Before running setup the worker disconnects unrelated inherited
descriptors, keeping its standard streams, private channels and listed
handles. The parent's copies stay open. See L<Future::IO::Routine>
for details of descriptor handling.

Only run trusted code in the workers. The private channels carry
serialized Perl data and provide no sandbox.

=head2 Serialization hooks

C<call> reserves a place before encoding its arguments. A hook such as
C<STORABLE_freeze> can submit another call, change the worker code or
start shutdown. Dispatch waits until preparation finishes. Never wait
synchronously on this pool from a hook. If encoding fails, the reservation
is released and the next queued call can proceed.

=head1 SEE ALSO

L<Future::IO>, L<Future::IO::Routine>, L<Future::IO::Channel>,
L<Future::AsyncAwait>, L<Future>

=head1 AUTHOR

John Napiorkowski E<lt>jjnapiork@cpan.orgE<gt>

=head1 COPYRIGHT AND LICENSE

Copyright 2026 John Napiorkowski. Portions copyright Paul Evans.

This is free software. You may redistribute it or modify it under
the same terms as Perl 5 itself.

=cut
