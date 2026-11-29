from eslib.verb import Verb, List, DumpVerb, RepeterVerb, CatVerb
from eslib.dispatcher import dispatcher, command, Dispatcher
from yaml import load, YAMLError
try:
    from yaml import CLoader as Loader
except ImportError:
    from yaml import Loader

def transform(values):
    values = values['index_templates']
    return {item['name']: item for item in values}


@dispatcher(object_name="index_template", default_filter_path='*.name')
class TemplatesDispatcher(Dispatcher):

    def fill_parser(self, parser):
        parser.add_option("-n", "--name", dest="template_name", default=None, help="nodes filter")

    def check_noun_args(self, running, template_name=None, **kwargs):
        running.template_name = template_name
        return super().check_noun_args(running, template_name=template_name, **kwargs)

    async def get(self, running, template_name=None, filter_path=None):
        values = await self.api.escnx.indices.get_index_template(name=template_name, filter_path=filter_path)
        return transform(values)


@command(TemplatesDispatcher)
class TemplatesList(List):

    async def action(self, element, running):
        values = await self.api.escnx.indices.get_index_template(element[0], filter_path='*.name,*.index_template.index_patterns')
        return transform(values)

    def to_str(self, running, item):
        name = item[0][0]
        value = item[1][name]['index_template']['index_patterns']
        return "%s patterns=%s" % (name, value)


@command(TemplatesDispatcher, verb='dump')
class TemplatesDump(DumpVerb):
    pass


@command(TemplatesDispatcher, verb='put')
class TemplatesPut(Verb):

    def fill_parser(self, parser):
        super().fill_parser(parser)
        parser.add_option("-f", "--template_file", dest="template_file_name", default=None)
        parser.add_option("-p", "--template_pattern", dest="template_pattern", default=[], action='append')
        parser.add_option("-c", "--composed_of", dest="composed_of", default=[], action='append')
        parser.add_option("-t", "--type_name", dest="type_name", default=None)

    def check_verb_args(self, running, *args, template_file_name=None, template_pattern=None, composed_of=None, type_name=None, **kwargs):
        if running.template_name is None:
            raise Exception("-n/--name mandatory is not defined")
        with open(template_file_name, "r") as template_file:
            try:
                running.template = load(template_file, Loader=Loader)
            except YAMLError as error:
                mark = getattr(error, 'problem_mark', None)
                if mark is not None:
                    raise Exception(
                        "invalid YAML in %s at line %d, column %d: %s"
                        % (template_file_name, mark.line + 1, mark.column + 1, getattr(error, 'problem', error))
                    ) from error
                raise Exception("invalid YAML in %s: %s" % (template_file_name, error)) from error
        if template_pattern is not None and len(template_pattern) > 0:
            running.template['index_patterns'] = template_pattern
        if composed_of is not None and len(composed_of) > 0:
            running.template['composed_of'] = running.template.get('composed_of', []) + composed_of
        return super().check_verb_args(running, *args, **kwargs)

    async def get(self, running, template_name, filter_path):
        return {}

    async def execute(self, running):
        val = await self.api.escnx.indices.put_index_template(name=running.template_name, body=running.template)
        return val

    def to_str(self, running, value):
        return "%s added" % running.template_name

"""
delete_template(*args, **kwargs)
Delete an index template by its name. http://www.elastic.co/guide/en/elasticsearch/reference/current/indices-templates.html

Parameters:	
name – The name of the template
master_timeout – Specify timeout for connection to master
timeout – Explicit operation timeout
"""

@command(TemplatesDispatcher, verb='delete')
class TemplatesDelete(RepeterVerb):

    async def action(self, element, *args, **kwargs):
        return await self.api.escnx.indices.delete_index_template(name=element[0])

    def check_verb_args(self, running):
        if running.template_name == '*' or running.template_name == '__all':
            raise Exception("won't destroy everything, -n/--name mandatory")
        return super().check_verb_args(running)

    def format(self, running, name, result):
        return "%s deleted" % name
