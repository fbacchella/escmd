from configparser import ConfigParser
from elasticsearch import Elasticsearch
from eslib.asynctransport import AsyncTransport
from eslib.exceptions import ESLibError, resolve_exception
from asyncio import create_task, ensure_future, wait, FIRST_COMPLETED
import copy
import urllib.parse
from enum import Enum


class TypeHandling(Enum):
    IMPLICIT = 'implicit'
    TRANSITION = 'transition'
    DEPRECATED = 'deprecated'


types_handling = {}
for th in TypeHandling:
    types_handling[th.value[0]] = th

def type_handling_resolver(value):
    str_value = str(value).lower()
    try_th = types_handling.get(str_value[0], None)
    if try_th is not None and len(str_value) <= len(try_th.value) and str_value == try_th.value[0:len(str_value)]:
        return try_th
    else:
        raise ConfigurationError('Invalid type handling: "%s"' % value)

class ConfigurationError(Exception):
    def __init__(self, value):
        super(ConfigurationError, self).__init__(value)
        self.error_message = value

    def __str__(self):
        return self.value.__str__


class Context(object):
    # The settings that store boolean values
    boolean_options = {'api': frozenset(['debug', 'kerberos', 'sniff']), 'logging': {}, 'kerberos': {}, 'ssl': frozenset(['verify_certs']), 'pycurl': {}, 'nodespools': {}}

    # The settings that store integer values
    integer_options = {'api': frozenset(['timeout', 'maxactive']), 'logging': {}, 'kerberos': {}, 'ssl': {}, 'pycurl': {}, 'nodespools': {}}

    # mapping from command line options to configuration options:
    arg_options = {'debug': ['api', 'debug'],
                   'username': ['api', 'username'],
                   'passwordfile': ['api', 'passwordfile'],
                   'kerberos': ['api', 'kerberos'],
                   'url': ['api', 'url'],
                   'transport_class': ['api', 'transport_class'],
                   'connection_class': ['api', 'connection_class'],
                   'sniff': ['api', 'sniff'],
                   'timeout': ['api', 'timeout'],
                   'typehandling': ['api', 'type_handling'],
                   'maxactive': ['api', 'maxactive'],
                   'impersonate': ['api', 'impersonate'],
                   'bearer_token': ['api', 'bearer_token'],
                   }

    # default values for connection
    default_settings = {
        'api': {
            'url': 'http://localhost:9200',
            'sniff': False,
            'username': None,
            'password': None,
            'passwordfile': None,
            'kerberos': False,
            'debug': False,
            'log': None,
            'user_agent': 'eslib/pycurl',
            'maxactive': 10,
            'timeout': 10,
            'transport_class': AsyncTransport,
            'connection_class': None,
            'http_version': None,
            'type_handling': TypeHandling.IMPLICIT.name,
            'impersonate': None,
            'bearer_token': None,
            'bearer_token_file': None,
        },
        'logging': {
            'filters': 'header,data,text',
        },
        'kerberos': {
            'ccache': None,
            'keytab': None,
            'principal': None,
        },
        'ssl': {
            'ca_certs_directory': None,
            'ca_certs_file': None,
            'verify_certs': True,
            'cert_file': None,
            'cert_type': None,
            'key_file': None,
            'key_type': None,
            'key_password': None,
        },
        'pycurl': {
            'libcurl_path': None,
            'pycurl_path': None
        },
        'nodespools': {}
    }

    def __init__(self, config_file=None, **kwargs):
        super(Context, self).__init__()
        self.connected = False

        # Check consistency of authentication setup
        explicit_user = 'password' in kwargs or 'passwordfile' in kwargs or 'username' in kwargs
        explicit_kerberos = 'kerberos' in kwargs and kwargs.get('kerberos')
        explicit_bearer_token = 'bearer_token' in kwargs and kwargs.get('bearer_token')
        explicit_bearer_token_file = 'bearer_token_file' in kwargs and kwargs.get('bearer_token_file')

        if explicit_user and explicit_kerberos:
            raise ConfigurationError('both kerberos and login/password authentication requested')

        if 'url' in kwargs and 'sniff' not in kwargs:
            kwargs['sniff'] = False

        config = ConfigParser()
        if config_file is not None:
            try:
                with open(config_file, mode='rt', encoding='utf-8') as f:
                    config.read_file(f)
            except OSError as e:
                raise ConfigurationError("Can't read configuration file '" + config_file + "': " + str(e))

        # Prepare the configuration with default settings
        self.current_config = copy.deepcopy(Context.default_settings)

        # Read the configuration
        for section in config.sections():
            for k,v in config.items(section):
                if k in Context.boolean_options[section]:
                    self.current_config[section][k] = config.getboolean(section, k)
                elif k in Context.integer_options[section]:
                    self.current_config[section][k] = config.getint(section, k)
                else:
                    self.current_config[section][k] = v

        # nodespools are declared as a comma separated list of node names
        for pool_name, node_list in self.current_config['nodespools'].items():
            self.current_config['nodespools'][pool_name] = [n.strip() for n in node_list.split(',') if n.strip() != '']

        # extract values from explicit arguments or else from config file
        for arg_name, arg_destination in Context.arg_options.items():
            if arg_name in kwargs:
                self.current_config[arg_destination[0]][arg_destination[1]] = kwargs.pop(arg_name)

        passwordfilename = self.current_config['api'].pop('passwordfile')
        if passwordfilename is not None:
            with open(passwordfilename,'r') as passwordfile:
                self.current_config['api']['password'] = passwordfile.read()

        if explicit_user:
            self.current_config['api']['kerberos'] = False
            self.current_config['api']['bearer_token'] = None
            if 'ssl' in self.current_config:
                self.current_config['ssl']['cert_file'] = None
                self.current_config['ssl']['key_file'] = None
        elif explicit_kerberos:
            self.current_config['api']['username'] = None
            self.current_config['api']['password'] = None
            self.current_config['api']['bearer_token'] = None
            if 'ssl' in self.current_config:
                self.current_config['ssl']['cert_file'] = None
                self.current_config['ssl']['key_file'] = None
        elif explicit_bearer_token or explicit_bearer_token_file:
            self.current_config['api']['username'] = None
            self.current_config['api']['password'] = None
            self.current_config['api']['kerberos'] = False
            if 'ssl' in self.current_config:
                self.current_config['ssl']['cert_file'] = None
                self.current_config['ssl']['key_file'] = None
            if explicit_bearer_token_file:
                with open(explicit_bearer_token_file) as f:
                    self.current_config['api']['bearer_token'] = f.read().strip()
        if self.current_config['api']['kerberos'] and self.current_config.get('kerberos', {}).get('keytab', None) is not None:
            import gssapi
            import os

            ccache = self.current_config['kerberos']['ccache']
            keytab = self.current_config['kerberos']['keytab']
            kname = self.current_config['kerberos']['principal']
            if kname is not None:
                kname = gssapi.Name(kname)

            gssapi.creds.Credentials(name=kname, usage='initiate', store={'ccache': ccache, 'client_keytab': keytab})
            os.environ['KRB5CCNAME'] = ccache

        if self.current_config['api']['url'] == None:
            raise ConfigurationError('incomplete configuration, Elastic url not found')
        if self.current_config['api']['username'] is None and self.current_config['api']['kerberos'] is None:
            raise ConfigurationError('not enough authentication informations')

        if self.current_config['api']['connection_class'] == None:
            self.check_pycurl(**self.current_config['pycurl'])

            from eslib.pycurlconnection import PyCurlConnection, http_versions, version_info
            from eslib.curldebug import CurlDebugType
            self.current_config['api']['connection_class'] = PyCurlConnection

        if str(self.current_config['api']['connection_class'].__name__) == 'PyCurlConnection':
            if self.current_config['logging']['filters'] is not None and self.current_config['api']['debug']:
                self.filter = 0
                filters = [x.strip() for x in self.current_config['logging']['filters'].split(',')]
                for f in filters:
                    self.filter |= CurlDebugType[f.upper()]

            if self.current_config['api']['http_version'] is not None and self.current_config['api']['http_version'] not in http_versions:
                raise ConfigurationError('Unknown http version')

            if self.current_config['api']['kerberos'] and 'SPNEGO' not in version_info.features:
                raise ConfigurationError('Kerberos authentication requested, but SPNEGO is not available')

        connect_url = urllib.parse.urlparse(self.current_config['api']['url'])
        if connect_url[0] != 'https':
            self.current_config.pop('ssl')
        else:
            # Default file format for x509 identity is PEM
            if self.current_config['ssl'].get('cert_file', None) is not None and self.current_config['ssl'].get('cert_type', None) is None:
                self.current_config['ssl']['cert_type'] = 'PEM'
            if self.current_config['ssl'].get('key_file', None) is not None and self.current_config['ssl'].get('key_type', None) is None:
                self.current_config['ssl']['key_type'] = 'PEM'

        self.type_handling = type_handling_resolver(self.current_config['api']['type_handling'])

    def get_nodespool(self, nodespool_name):
        """
        Resolve a nodespool name, declared in the [nodespools] section of the configuration file,
        into the list of node names it contains.
        :param nodespool_name: the name of the nodespool
        :return: a list of node names
        """
        nodespools = self.current_config.get('nodespools', {})
        if nodespool_name not in nodespools:
            raise ESLibError("Unknown nodespool: '%s'" % nodespool_name)
        return nodespools[nodespool_name]

    def resolve_node_name(self, node_name=None, nodespool_name=None):
        """
        Mutualize the resolution of the --node and --nodespool arguments into a single node_name. The options --node and
        --nodespool are mutually exclusive.
        :param node_name: the node_name explicitly given, if any
        :param nodespool_name: the nodespool_name given, if any
        :return: node_name unchanged, or the node names of the nodespool, if nodespool_name is given
        """
        if nodespool_name is not None:
            if node_name is not None:
                raise ESLibError("--node and --nodespool are mutually exclusive")
            node_name = ','.join(self.get_nodespool(nodespool_name))
        return node_name

    def check_pycurl(self, libcurl_path=None, pycurl_path=None):
        # Some distributions provides really old curl and pycurl
        # So a custom definition can be provided
        if libcurl_path is not None:
            from ctypes import cdll
            cdll.LoadLibrary(libcurl_path)

        if pycurl_path is not None:
            import importlib.util
            import sys
            pycurlspec = importlib.util.spec_from_file_location('pycurl', pycurl_path)
            sys.modules[pycurlspec.name] = pycurlspec.loader.load_module()

    def connect(self, parent=None):
        if parent is not None:
            self.multi_handle = parent.multi_handle
            self.curl_perform_task = parent.curl_perform_task
            self.loop = parent.loop
        else:
            from eslib.pycurlconnection import PyCurlMultiHander
            import asyncio
            self.loop = asyncio.get_event_loop()
            self.multi_handle = PyCurlMultiHander(self.current_config['api']['maxactive'], loop=self.loop)
            self.curl_perform_task = None

        cnxprops={'multi_handle': self.multi_handle,
                  'timeout': self.current_config['api']['timeout']}
        if self.current_config['api']['debug']:
            cnxprops.update({
                'debug': self.current_config['api']['debug'],
                'debug_filter': self.filter
            })

        if self.current_config['api']['sniff']:
            cnxprops.update({
                'sniff_on_start': True,
                'sniff_on_connection_fail': True,
                'sniff_timeout': 60
            })
        else:
            cnxprops.update({
                'sniff_on_start': False
            })

        if self.current_config['api']['user_agent'] is not None:
            cnxprops.update({
                'user_agent': self.current_config['api']['user_agent'],
            })

        if self.current_config['api']['http_version'] is not None:
            cnxprops.update({
                'http_version': self.current_config['api']['http_version'],
            })

        if self.current_config['api']['impersonate'] is not None:
            cnxprops.update({
                'impersonate': self.current_config['api']['impersonate'],
            })

        if self.current_config['api']['bearer_token'] is not None:
            cnxprops.update({
                'bearer_token': self.current_config['api']['bearer_token'],
            })

        if self.current_config['api']['username'] is not None and self.current_config['api']['password'] is not None:
            http_auth = (self.current_config['api']['username'], self.current_config['api']['password'])
        else:
            http_auth = None

        if 'ssl' in self.current_config:
            ssl_opts = self.current_config['ssl']
            use_ssl = True
            verify_certs = self.current_config['ssl'].pop('verify_certs')
        else:
            ssl_opts = None
            use_ssl = False
            verify_certs = False

        self.escnx = Elasticsearch(self.current_config['api']['url'],
                                   transport_class=self.current_config['api']['transport_class'],
                                   connection_class=self.current_config['api']['connection_class'],
                                   use_ssl=use_ssl, verify_certs=verify_certs, ssl_opts=ssl_opts,
                                   kerberos=self.current_config['api']['kerberos'],
                                   http_auth=http_auth,
                                   **cnxprops)
        if self.curl_perform_task is None:
            self.curl_perform_task = ensure_future(self.multi_handle.perform())
        if parent is None:
            return self.perform_query(self.escnx.ping())
        else:
            return True

    def perform_query(self, query):
        async def looper():
            done, pending = await wait((create_task(query), self.curl_perform_task), return_when=FIRST_COMPLETED)
            return done, pending

        done, pending = self.loop.run_until_complete(looper())
        # done contain either a result/exception from run_phrase or an exception from multi_handle.perform()
        # In both case, the first result is sufficient
        for i in done:
            ex = i.exception()
            if ex is not None:
                raise resolve_exception(ex)
            else:
                running = i.result()
            # If running is None, run_phrase excited with sys.exit, because of argparse
            if running is not None:
                return running

    def disconnect(self):
        if self.loop is not None:
            self.multi_handle.running = False
            self.loop.run_until_complete(self.curl_perform_task)
            self.loop.stop()
            self.loop.close()
            self.loop = None
        self.escnx = None
        self.connected = False

    @property
    def timeout(self):
        return self.current_config['api']['timeout']
