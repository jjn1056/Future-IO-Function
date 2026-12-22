use strict;
use warnings;
use Test2::V0;

ok lives { require Future::IO::Function }, 'load without selecting an event loop' or diag $@;
ok !$INC{'IO/Async/Loop.pm'} && !$INC{'UV.pm'}, 'application chooses the backend';
done_testing;
