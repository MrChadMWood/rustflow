"""Explicit public-CLI adaptations; expectations remain bound to original oracles."""
import json
import struct
from pathlib import Path

ORACLES = Path(__file__).resolve().parents[1] / 'tests/fixtures/yaml/oracles'
ORACLE_NAMES = ('typed_scalar_oracle', 'schema_oracle', 'document_oracle', 'lexical_oracle', 'span_oracle')
# The immutable v1 manifest keeps the original provenance locators. Resolve
# only these known sources, never an arbitrary path from a corpus manifest.
ORACLE_SOURCES = {
    f'qualification/candidates/yaml-parsers/{name}.py': ORACLES / f'{name}.py'
    for name in ORACLE_NAMES
}

HEADER=b'schema_version: 1\ndag_id: a\nsteps: {}\nparameters:\n'
FIXED_SCALAR_BYTES=sum(len(value) for value in ('schema_version','1','dag_id','a','steps','parameters'))


def parameters(source):
    """Embed a mapping as workflow parameters; return original-byte position map.

    BOM/directive signatures remain at document start. Mapping content gets exactly
    two indentation bytes per physical line, including CR/CRLF. This is an explicit
    adapted input, never a claim that the original scalar/lexical file was parsed
    as a standalone workflow. No parser supplies these expected offsets.
    """
    original=source.encode();header=0
    if original.startswith(b'\xef\xbb\xbf'):header=3
    if original[header:].startswith(b'%YAML'):
        directive=b'%YAML 1.2\n---\n'
        if not original[header:].startswith(directive):raise ValueError('Unqualified directive adaptation')
        header+=len(directive)
    output=bytearray(original[:header]+HEADER);mapping=[None]*(len(original)+1)
    for index in range(header):mapping[index]=index
    line_start=True
    for index in range(header,len(original)):
        if line_start:output.extend(b'  ');line_start=False
        mapping[index]=len(output);byte=original[index];output.append(byte)
        if byte==10 or byte==13 and (index+1==len(original) or original[index+1]!=10):line_start=True
    mapping[len(original)]=len(output)
    return bytes(output),mapping


def scalar_source(fixture):
    raw=fixture['raw'];style=fixture['style']
    if style=='SingleQuoted':lexeme="'"+raw.replace("'","''")+"'"
    elif style=='DoubleQuoted':lexeme=json.dumps(raw,ensure_ascii=False)
    elif style in ('Literal','Folded'):lexeme=('|-' if style=='Literal' else '>-')+'\n'+('  '+raw+'\n' if raw else '')
    else:lexeme=raw
    return parameters('v: '+lexeme+('' if lexeme.endswith('\n') else '\n'))[0]


def expected_value(tag,payload):
    if tag=='null':return dict(tag='null')
    if tag=='bool':return dict(tag='bool',value=payload=='true')
    if tag=='int':return dict(tag='int',decimal=payload)
    if tag=='f64':return dict(tag='f64',bits=payload)
    return dict(tag='text',value=bytes.fromhex(payload).decode())


def tagged(value):
    if value is None:return dict(tag='null')
    if type(value) is bool:return dict(tag='bool',value=value)
    if type(value) is int:return dict(tag='int',decimal=str(value))
    if type(value) is float:return dict(tag='f64',bits=struct.pack('>d',value).hex())
    if type(value) is str:return dict(tag='text',value=value)
    if type(value) is list:return dict(tag='list',items=[tagged(item) for item in value])
    return dict(tag='map',entries={key:tagged(item) for key,item in value.items()})


def at(value,pointer):
    for token in pointer.split('/')[1:]:
        token=token.replace('~1','/').replace('~0','~')
        value=value['entries'][token] if value['tag']=='map' else value['items'][int(token)]
    return value


def position(source,offset):
    prefix=source[:offset].decode().removeprefix('\ufeff').replace('\r\n','\n').replace('\r','\n')
    return prefix.count('\n')+1,len(prefix.rsplit('\n',1)[-1])+1


def overrides(family,limits):
    result={}
    for key,value in limits.items():
        if family=='scalar' and key=='bytes':
            result['inline_value_bytes']=FIXED_SCALAR_BYTES+len('v')+value
        elif key=='typing_bytes':result['inline_value_bytes']=FIXED_SCALAR_BYTES+value
        else:
            field={'work':'parser_work','integer_digits':'integer_digits','response':'query_bytes','retained_bytes':'metadata_document_bytes','bytes':'source_bytes','input_bytes':'source_bytes','depth':'source_depth','events':'source_tokens','key_bytes':'map_key_bytes','scalar_bytes':'inline_value_bytes'}[key]
            result[field]=value
    return result
