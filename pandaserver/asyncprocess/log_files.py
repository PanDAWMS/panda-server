"""
The files under panda_config.logdir that the async log requests may list and read.

They are the logs of the services, whose names start with "panda-", and the standard output and error of the processes
of the services, which their units append to, e.g. panda_daemon_stdout.log and panda_jedi_stderr.log. Each comes with
the files rotated from it, whose names add "-" and the date. The other files there are not, e.g. panda_server_access_log
of httpd, which holds the addresses of the clients.
"""

import re

# the standard output or error of the process of a service, or a file rotated from it
_STD_STREAM_LOG = re.compile(r"panda_[a-z0-9]+_std(?:out|err)\.log(?:-|\Z)")


def is_log_file(file_name: str) -> bool:
    """Tell whether a file under the log directory is one the async log requests may list and read."""
    return file_name.startswith("panda-") or _STD_STREAM_LOG.match(file_name) is not None
