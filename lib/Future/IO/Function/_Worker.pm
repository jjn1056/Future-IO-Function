package Future::IO::Function::_Worker;

use strict;
use warnings;

sub _send_reply {
    my ($out, $reply) = @_;
    return if eval { $out->send($reply); 1 };
    my $error = $@;
    # Only a preparation failure guarantees no bytes were written. Keep
    # the fallback independent of the size of the original diagnostic.
    die $error unless ref($error) eq 'Future::IO::Channel::EncodeError';
    # Preserve a throw even if the original exception could not be sent.
    my $type = $reply->[0] eq 'e' ? 'e' : 'fail';
    $out->send($reply->[0] eq 'retire'
        ? ['retire', 'Init failed', 'init']
        : [$type, 'Cannot encode result', 'encode']);
}

# A failed initializer has no request yet. Read one before replying so
# its error goes to the right caller and idle failures cannot spin.
sub init_failed {
    my ($in, $out, $message) = @_;
    _send_reply($out, ['retire', $message || 'Init failed', 'init']) if $in->recv;
    return 0;
}

# BEGIN port of IO-Async 0.805 lib/IO/Async/Internals/FunctionWorker.pm
#  2026-12-21  Report initialization and encoding failures over Future::IO channels.
#  You may distribute under the terms of either the GNU General Public License
#  or the Artistic License (the same terms as Perl itself)
#
#  (C) Paul Evans, 2011-2024 -- leonerd@leonerd.org.uk


sub runloop {
    my ($code, $arg_channel, $ret_channel) = @_;

    while (my $args = $arg_channel->recv) {
        my @ret;
        my $ok = eval { @ret = $code->(@$args); 1 };
        if ($ok) {
            _send_reply($ret_channel, [r => @ret]);
        }
        elsif (ref($@) eq 'ARRAY') {
            my $error = $@;
            _send_reply($ret_channel, $error->[0] ? [e => @$error]
                : [e => 'Invalid failure tuple', 'error']);
        }
        else {
            chomp(my $e = "$@");
            _send_reply($ret_channel, [e => $e || 'Worker callback failed', 'error']);
        }
    }
}

sub run_worker {
    my ($arg_channel, $ret_channel) = @_;
    my $initial = $arg_channel->recv or return 0;
    my ($module, $func, $init_func, @init_args) = @$initial;
    my $code;
    my $ok = eval {
        (my $file = "$module.pm") =~ s{::}{/}g;
        require $file;
        $code = $module->can($func) or die "Module '$module' has no '$func'\n";
        if (defined $init_func) {
            my $init = $module->can($init_func) or die "Module '$module' has no '$init_func'\n";
            $init->(@init_args);
        }
        1;
    };
    return init_failed($arg_channel, $ret_channel, "$@") unless $ok;
    runloop($code, $arg_channel, $ret_channel);
    return 0;
}
# END port of IO::Async::Internals::FunctionWorker

1;
