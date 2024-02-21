# Copyright (c) 2025 StackHPC Ltd.
#
# GNU General Public License v3.0+ (see COPYING or
# https://www.gnu.org/licenses/gpl-3.0.txt)

DOCUMENTATION = '''
    name: stats
    type: notification
    short_description: Save Ansible statistics to a JSON file
    options:
        kolla_stats_path:
            description: path of the JSON statistics file.
            ini:
                - section: callback_kolla_stats
                  key: kolla_stats_path
            env:
                - name: ANSIBLE_KOLLA_STATS_PATH
            default: "$HOME/.ansible/kolla_stats/kolla_stats.json"
            type: path
    description:
        - This plugin produces a JSON dump of statistics in a file.
        - "Statistics collected include:"
        - the count and names of failed and unreachable hosts
        - whether execution failed with no hosts remaining
'''

EXAMPLES = '''
Example statistics file contents: |
    {
        "failed_host_count": 1,
        "unreachable_host_count": 0,
        "failed_hosts": [
            "example-host-1"
        ],
        "unreachable_hosts": [],
        "no_hosts_remaining": false
    }
'''

import json
import os
from typing import List

from ansible.module_utils._text import to_bytes
from ansible.module_utils._text import to_text
from ansible.plugins.callback import CallbackBase
from ansible.utils.path import makedirs_safe


class Stats(object):
    """Kolla Ansible statistics."""

    failed_host_count: int
    unreachable_host_count: int
    failed_hosts: List[str]
    unreachable_hosts: List[str]
    no_hosts_remaining: bool

    def __init__(self, failed_host_count=0, unreachable_host_count=0,
                 failed_hosts=None, unreachable_hosts=None,
                 no_hosts_remaining=False):
        self.failed_host_count = failed_host_count
        self.unreachable_host_count = unreachable_host_count
        self.failed_hosts = failed_hosts or []
        self.unreachable_hosts = unreachable_hosts or []
        self.no_hosts_remaining = no_hosts_remaining

    def to_json(self):
        return json.dumps(self.__dict__)


class CallbackModule(CallbackBase):
    """Callback plugin that collects Ansible statistics"""

    CALLBACK_VERSION = 2.0
    CALLBACK_TYPE = 'aggregate'
    CALLBACK_NAME = 'openstack.kolla.stats'
    CALLBACK_NEEDS_ENABLED = True

    def set_options(self, task_keys=None, var_options=None, direct=None):
        """Set options used by the plugin."""

        super(CallbackModule, self).set_options(task_keys=task_keys,
                                                var_options=var_options,
                                                direct=direct)

        self.path = self.get_option('kolla_stats_path')
        self.no_hosts_remaining = False

    def write_stats(self, buf):
        """Write Kolla Ansible statistics to kolla_stats_path file."""

        buf = to_bytes(buf)
        directory = os.path.dirname(self.path)
        try:
            makedirs_safe(directory)
        except (OSError, IOError) as e:
            self._display.error(u"Unable to access or create the configured "
                                "directory (%s): %s" %
                                (to_text(directory), to_text(e)))
            raise

        try:
            path = to_bytes(self.path)
            with open(path, 'wb+') as fd:
                fd.write(buf)
        except (OSError, IOError) as e:
            self._display.error(u"Unable to write to stats file %s: %s" %
                                (to_text(self.path), to_text(e)))
            raise

    def v2_playbook_on_play_start(self, play):
        """Create an empty list on playbook start.

        A host is added to this list when a task targeting it
        succeeds, and removed from it when a task targeting it fails,
        or the host is unreachable.
        """
        self.current_ok_hosts = []

    def v2_runner_on_ok(self, result, **kwargs):
        """Add host to list of ok hosts when a task succeeds."""
        host = result._host.name
        if host not in self.current_ok_hosts:
            self.current_ok_hosts.append(host)

    def v2_runner_on_unreachable(self, result):
        """Remove host from list of ok hosts when it is unreachable."""
        host = result._host.name
        if host in self.current_ok_hosts:
            self.current_ok_hosts.remove(host)

    def v2_runner_on_failed(self, result, **kwargs):
        """Remove host from list of ok hosts a task fails."""
        host = result._host.name
        if host in self.current_ok_hosts:
            self.current_ok_hosts.remove(host)

    def v2_playbook_on_stats(self, stats):
        """Assemble the Kolla Ansible stats object.

        v2_playbook_on_stats is called after playbook tasks
        have completed.
        """

        s = Stats()
        hosts = stats.processed.keys()
        for h in hosts:
            t = stats.summarize(h)
            if t['failures']:
                s.failed_host_count += 1
                s.failed_hosts.append(h)
            if t['unreachable']:
                s.unreachable_host_count += 1
                s.unreachable_hosts.append(h)

        # self.current_ok_hosts is a list of hosts for which the
        # last attempted task was successful. If this list is empty,
        # we can assume that we finished early because there are no
        # hosts remaining.
        if len(self.current_ok_hosts) == 0:
            s.no_hosts_remaining = True

        self.write_stats(s.to_json())
