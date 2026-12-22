package PoolWorker;

use strict;
use warnings;
use Future;
use Future::IO::Function;
our @ISA = ('Future::IO::Function::Worker');
sub DESTROY {}

# Keep replies, process exit and the rest of cleanup independently gated.
sub new           { bless { exit => Future->new, closed => Future->new }, shift }
sub result_future { $_[0]{exit} }
sub stop          { $_[0]{stops}++; $_[0]{closed} }
sub recv          { $_[0]{reply} = Future->new }
sub answer        { shift->{reply}->done(['r', @_]) }

sub collect {
    my ($self, @failure) = @_;
    $self->{exit}->done unless $self->{exit}->is_ready;
    @failure ? $self->{closed}->fail(@failure) : $self->{closed}->done;
}

1;
