# Adapted from IO-Async 0.805 t/42function.t by Paul Evans.
# 2026-12-21  Drive the tests with Future::IO in place of IO::Async::Loop.
# Distributed under the same terms as Perl itself.
use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO;
use Future::IO::Function;
alarm 30;

sub wait_for (&) {
    my ($ready) = @_;
    Future::IO->sleep(0.001)->get until $ready->();
}

sub wait_for_future { $_[0]->await }

# by future
{
   my $function = Future::IO::Function->new(
      min_workers => 1,
      max_workers => 1,
      code => sub { return $_[0] + $_[1] },
   );

   ok( defined $function, '$function defined' );
   isa_ok( $function, [ "Future::IO::Function" ], '$function isa Future::IO::Function' );

   $function->start->get;

   is( $function->workers, 1, '$function has 1 worker' );
   is( $function->workers_busy, 0, '$function has 0 workers busy' );
   is( $function->workers_idle, 1, '$function has 1 workers idle' );

   my $future = $function->call(
      args => [ 10, 20 ],
   );

   isa_ok( $future, [ "Future" ], '$future isa Future' );

   is( $function->workers_busy, 1, '$function has 1 worker busy after ->call' );
   is( $function->workers_idle, 0, '$function has 0 worker idle after ->call' );

   wait_for { $future->is_ready };

   my ( $result ) = $future->get;

   is( $result, 30, '$result after call returns by future' );

   is( $function->workers_busy, 0, '$function has 0 workers busy after call returns' );
   is( $function->workers_idle, 1, '$function has 1 workers idle after call returns' );

   # ->stop future
   wait_for_future my $stop_f = $function->stop;
   ok( !$stop_f->failure, '$stop_f succeeds' );

   $function->stop->get;
}

# by callback
{
   my $function = Future::IO::Function->new(
      min_workers => 1,
      max_workers => 1,
      code => sub { return $_[0] + $_[1] },
   );

   $function->start->get;

   my $result;

   $function->call(
      args => [ 10, 20 ],
      on_return => sub { $result = shift },
      on_error  => sub { die "Test failed early - @_" },
   );

   wait_for { defined $result };

   is( $result, 30, '$result after call returns by callback' );

   $function->stop->get;
}

# Test queueing
{
   my $function = Future::IO::Function->new(
      min_workers => 1,
      max_workers => 1,
      code => sub { return $_[0] + $_[1] },
   );

   $function->start->get;

   my @result;

   my $f1 = $function->call(
      args => [ 1, 2 ],
      on_return => sub { push @result, shift },
      on_error  => sub { die "Test failed early - @_" },
   );
   my $f2 = $function->call(
      args => [ 3, 4 ],
      on_return => sub { push @result, shift },
      on_error  => sub { die "Test failed early - @_" },
   );

   is( $function->workers, 1, '$function->workers is still 1 after 2 calls' );

   isa_ok( $f1, [ "Future" ], '$f1 isa Future' );
   isa_ok( $f2, [ "Future" ], '$f2 isa Future' );

   wait_for { @result == 2 };

   is( \@result, [ 3, 7 ], '@result after both calls return' );

   is( $function->workers, 1, '$function->workers is still 1 after 2 calls return' );

   $function->stop->get;
}

# Queue priority
{
   my $serial = 0;
   my $function = Future::IO::Function->new(
      # Keep exactly 1 process so captured lexical works for testing
      min_workers => 1,
      max_workers => 1,
      code => sub { return $serial++ },
   );

   $function->start->get;

   # Push something just to make the function busy first
   $function->call( args => [], on_return => sub {}, on_error => sub {} );

   my $f = Future->needs_all(
      $function->call( args => [] ), # no priority
      $function->call( args => [], priority => 1 ),
      $function->call( args => [], priority => 1 ),
      $function->call( args => [], priority => 2 ),
   );

   is( [ ( wait_for_future $f )->get ],
      [ 4, 2, 3, 1 ], '$function->call with priority enqueues correctly' );

   $function->stop->get;
}

# References
{
   my $function = Future::IO::Function->new(
      code => sub { return ref( $_[0] ), \$_[1] },
   );

   $function->start->get;

   my @result;

   $function->call(
      args => [ \'a', 'b' ],
      on_return => sub { @result = @_ },
      on_error  => sub { die "Test failed early - @_" },
   );

   wait_for { scalar @result };

   is( \@result, [ 'SCALAR', \'b' ], 'Call and result preserves references' );

   $function->stop->get;
}

# Exception throwing
{
   my $line = __LINE__ + 2;
   my $function = Future::IO::Function->new(
      code => sub { die shift },
   );

   $function->start->get;

   my $err;

   my $f = $function->call(
      args => [ "exception name" ],
      on_return => sub { },
      on_error  => sub { $err = shift },
   );

   wait_for { defined $err };

   like( $err, qr/^exception name at \Q$0\E line \d+\.$/, '$err after exception' );

   is( [ $f->failure ],
              [ "exception name at $0 line $line.", error => ],
              '$f->failure after exception' );

   $function->stop->get;
}

# Throwing exceptions with details
{
   my $function = Future::IO::Function->new(
      code => sub { die [ "A message\n", category => 123, 456 ] },
   );

   $function->start->get;

   my $f = wait_for_future $function->call(
      args => [],
   );

   is( [ $f->failure ],
              [ "A message\n", category => 123, 456 ],
              '$f->failure after exception with detail' );

   $function->stop->get;
}

# max_workers
{
   my $count = 0;

   my $function = Future::IO::Function->new(
      max_workers => 1,
      code => sub { $count++; die "$count\n" },
      exit_on_die => 0,
   );

   $function->start->get;

   my @errs;
   $function->call(
      args => [],
      on_return => sub { },
      on_error  => sub { push @errs, shift },
   );
   $function->call(
      args => [],
      on_return => sub { },
      on_error  => sub { push @errs, shift },
   );

   wait_for { scalar @errs == 2 };

   is( \@errs, [ "1", "2" ], 'Closed variables preserved when exit_on_die => 0' );

   $function->stop->get;
}

# exit_on_die
{
   my $count = 0;

   my $function = Future::IO::Function->new(
      max_workers => 1,
      code => sub { $count++; die "$count\n" },
      exit_on_die => 1,
   );

   $function->start->get;

   my @errs;
   $function->call(
      args => [],
      on_return => sub { },
      on_error  => sub { push @errs, shift },
   );
   $function->call(
      args => [],
      on_return => sub { },
      on_error  => sub { push @errs, shift },
   );

   wait_for { scalar @errs == 2 };

   is( \@errs, [ "1", "1" ], 'Closed variables preserved when exit_on_die => 1' );

   $function->stop->get;
}

# init_code
{
   my $captured;
   my $function = Future::IO::Function->new(
      init_code => sub { $captured = 10 },
      code => sub { return $captured },
   );

   $function->start->get;

   my $f = wait_for_future $function->call(
      args => [],
   );

   is( scalar $f->get, 10, 'init_code can side-effect captured variables' );

   $function->stop->get;
}

# module + func in all models
for my $model (qw(fork spawn)) {
      my $function = Future::IO::Function->new(
         model  => $model,
         # We're sure to have List::Util::sum available as that has been core since 5.8
         module => "List::Util",
         func   => "sum",
      );

      $function->start->get;

      my $f = wait_for_future $function->call( args => [ 10, 20, 30 ] );

      is( scalar $f->get, 60, "result by module + func in '$model' model" );
      $function->stop->get;
}

done_testing;
