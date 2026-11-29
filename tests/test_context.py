import os
import tempfile
import unittest

from eslib.context import Context
from eslib.exceptions import ESLibError
import eslib.nodes


class DummyConnection:
    pass


class NodespoolsParsingTestCase(unittest.TestCase):
    """
    Tests the parsing of the [nodespools] section of the .ini configuration file.
    These tests don't need any connection to an Elasticsearch cluster.
    """

    def _make_context(self, ini_content):
        fd, path = tempfile.mkstemp(suffix='.ini')
        try:
            with os.fdopen(fd, 'wt', encoding='utf-8') as f:
                f.write(ini_content)
            return Context(config_file=path, connection_class=DummyConnection)
        finally:
            os.remove(path)

    def test_nodespools_are_parsed_as_lists(self):
        ctx = self._make_context(
            "[nodespools]\n"
            "hot = node1, node2,node3\n"
            "warm = node4,node5\n"
        )
        self.assertEqual(ctx.current_config['nodespools'], {
            'hot': ['node1', 'node2', 'node3'],
            'warm': ['node4', 'node5'],
        })

    def test_no_nodespools_section(self):
        ctx = self._make_context("[api]\nsniff = False\n")
        self.assertEqual(ctx.current_config['nodespools'], {})

    def test_get_nodespool_returns_node_list(self):
        ctx = self._make_context("[nodespools]\nhot = node1,node2,node3\n")
        self.assertEqual(ctx.get_nodespool('hot'), ['node1', 'node2', 'node3'])

    def test_get_unknown_nodespool_raises(self):
        ctx = self._make_context("[nodespools]\nhot = node1,node2\n")
        with self.assertRaises(ESLibError):
            ctx.get_nodespool('unknown')


class ResolveNodeNameTestCase(unittest.TestCase):
    """
    Tests the mutualized resolution of --node and --nodespool done by Context.resolve_node_name,
    including the conflict check between the two arguments. These tests don't need any connection
    to an Elasticsearch cluster.
    """

    def _make_context(self, ini_content):
        fd, path = tempfile.mkstemp(suffix='.ini')
        try:
            with os.fdopen(fd, 'wt', encoding='utf-8') as f:
                f.write(ini_content)
            return Context(config_file=path, connection_class=DummyConnection)
        finally:
            os.remove(path)

    def test_nodespool_resolved_to_node_names(self):
        ctx = self._make_context("[nodespools]\nhot = node1,node2\n")
        self.assertEqual(ctx.resolve_node_name(node_name=None, nodespool_name='hot'), 'node1,node2')

    def test_plain_node_is_returned_unchanged(self):
        ctx = self._make_context("[nodespools]\nhot = node1,node2\n")
        self.assertEqual(ctx.resolve_node_name(node_name='myNode', nodespool_name=None), 'myNode')

    def test_no_node_nor_nodespool_returns_none(self):
        ctx = self._make_context("[nodespools]\nhot = node1,node2\n")
        self.assertIsNone(ctx.resolve_node_name(node_name=None, nodespool_name=None))

    def test_node_and_nodespool_are_mutually_exclusive(self):
        ctx = self._make_context("[nodespools]\nhot = node1,node2\n")
        with self.assertRaises(ESLibError):
            ctx.resolve_node_name(node_name='myNode', nodespool_name='hot')

    def test_unknown_nodespool_raises(self):
        ctx = self._make_context("[nodespools]\nhot = node1,node2\n")
        with self.assertRaises(ESLibError):
            ctx.resolve_node_name(node_name=None, nodespool_name='unknown')


class FakeApi:
    def __init__(self, nodespools):
        self.nodespools = nodespools

    def get_nodespool(self, name):
        if name not in self.nodespools:
            raise ESLibError("Unknown nodespool: '%s'" % name)
        return self.nodespools[name]

    def resolve_node_name(self, node_name=None, nodespool_name=None):
        return Context.resolve_node_name(self, node_name=node_name, nodespool_name=nodespool_name)


class Running:
    pass


class NodespoolArgTestCase(unittest.TestCase):
    """
    Tests that --nodespool is correctly resolved to a list of node names by the
    'node' noun dispatcher, without needing a connection to an Elasticsearch cluster.
    """

    def setUp(self):
        self.dispatcher = eslib.nodes.NodesDispatcher()
        self.dispatcher.api = FakeApi({'hot': ['node1', 'node2']})

    def test_nodespool_resolved_to_node_names(self):
        running = Running()
        self.dispatcher.check_noun_args(running, node_name=None, nodespool_name='hot')
        self.assertEqual(running.node_name, 'node1,node2')

    def test_node_and_nodespool_are_mutually_exclusive(self):
        running = Running()
        with self.assertRaises(ESLibError):
            self.dispatcher.check_noun_args(running, node_name='myNode', nodespool_name='hot')

    def test_plain_node_still_works(self):
        running = Running()
        self.dispatcher.check_noun_args(running, node_name='myNode', nodespool_name=None)
        self.assertEqual(running.node_name, 'myNode')

    def test_unknown_nodespool_raises(self):
        running = Running()
        with self.assertRaises(ESLibError):
            self.dispatcher.check_noun_args(running, node_name=None, nodespool_name='unknown')


if __name__ == '__main__':
    unittest.main()
