import * as Avro from '../index';

const e = Avro.parseType({
  name: 'enum',
  type: 'enum',
  symbols: ['foo', 'bar', 'baz'],
});

const _record = Avro.parseType({
  name: 'record',
  type: 'record',
  fields: [{name: 'enum', type: ['null', e], default: null}],
});
