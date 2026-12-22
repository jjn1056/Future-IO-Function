package NoIOAsync;

use strict;
use warnings;

our $attempts = 0;

# A missing optional module is often ignored under eval. Fail the
# process even in that case, including in workers that use _exit.
unshift @INC, sub {
    my ($hook, $file) = @_;
    return unless $file =~ m{\AIO/Async(?:\.pm\z|/)};
    ++$attempts;
    warn "Unexpected IO::Async dependency in UV tests ($file)\n";
    exit 1;
};

1;
