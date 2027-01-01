'use strict';

const {promisify} = require('node:util');

let specs = require('@avro/idl'),
  assert = require('assert'),
  path = require('path');

let DPATH = path.join(__dirname, 'fixtures');

suite('specs', () => {
  suite('assembleProtocol', () => {
    const assembleProtocol = promisify(specs.assembleProtocol);

    test('missing file', async () => {
      await assert.rejects(assembleProtocol('./dat/foo'));
    });

    test('single file', async () => {
      let fpath = path.join(DPATH, 'Hello.avdl');
      const schema = await assembleProtocol(fpath);
      assert.deepEqual(schema, {
        namespace: 'org.apache.avro.test',
        protocol: 'Simple',
        doc: 'An example protocol in Avro IDL.\n\nInspired by the Avro specification IDL page:\nhttps://avro.apache.org/docs/current/idl.html#example',
        types: [
          {
            aliases: ['org.foo.KindOf'],
            doc: 'An enum.',
            type: 'enum',
            name: 'Kind',
            symbols: ['FOO', 'BAR', 'BAZ'],
          },
          {
            doc: 'An enum with a default value.',
            type: 'enum',
            name: 'Letters',
            symbols: ['A', 'B', 'C'],
            default: 'A',
          },
          {type: 'fixed', doc: 'A fixed.', name: 'MD5', size: 16},
          {
            type: 'record',
            name: 'TestRecord',
            doc: 'A record.',
            fields: [
              {
                type: {type: 'string', foo: 'first and last'},
                order: 'ignore',
                name: 'name',
              },
              {type: 'Kind', order: 'descending', name: 'kind'},
              {type: 'MD5', name: 'hash'},
              {
                doc: 'A field.',
                type: ['MD5', 'null'],
                aliases: ['hash'],
                name: 'nullableHash',
              },
              {
                type: {
                  type: 'array',
                  items: {type: 'long', logicalType: 'date'},
                },
                name: 'arrayOfDates',
              },
              {
                type: {type: 'map', values: 'boolean'},
                name: 'someMap',
                default: {true: true},
              },
              {
                doc: '',
                type: 'string',
                name: 'fieldWithEmptyDoc',
              },
            ],
          },
          {
            type: 'error',
            name: 'TestError',
            doc: 'An error.',
            fields: [{type: 'string', name: 'message'}],
          },
          {type: 'error', name: 'EmptyError', fields: []},
        ],
        messages: {
          hello: {
            doc: 'Greeting.',
            response: 'string',
            request: [{type: 'string', name: 'greeting', default: 'hi'}],
          },
          echo: {
            response: 'TestRecord',
            request: [{type: 'TestRecord', name: 'record'}],
          },
          add: {
            doc: 'Adding.',
            response: 'int',
            request: [
              {type: 'int', name: 'arg1'},
              {type: 'int', name: 'arg2'},
            ],
          },
          echoBytes: {
            doc: 'Echoing.',
            response: 'bytes',
            request: [{type: 'bytes', name: 'data'}],
          },
          error: {response: 'null', request: [], errors: ['TestError']},
          errors: {
            response: 'string',
            request: [],
            errors: ['TestError', 'EmptyError'],
          },
          ping: {response: 'null', request: [], 'one-way': true},
          pong: {response: 'null', request: [], 'one-way': true},
        },
      });
    });

    test('custom file', async () => {
      let fpath = path.join(DPATH, 'Custom.avdl');
      const schema = await assembleProtocol(fpath);
      assert.deepEqual(schema, {
        doc: 'A protocol using advanced features.',
        namespace: 'org.apache.avro.test',
        messages: {
          ok: {
            response: {type: 'enum', symbols: ['SUCCESS', 'FAILURE']},
            request: [],
          },
          hash: {
            response: 'int',
            request: [
              {
                name: 'fixed',
                type: {type: 'fixed', size: 2},
                default: 'aa',
              },
              {type: 'long', name: 'length'},
            ],
          },
          import: {
            response: 'null',
            request: [],
            'one-way': true,
          },
        },
        types: [
          {
            type: 'record',
            name: 'Person',
            fields: [
              {
                type: {
                  type: 'enum',
                  name: 'Name',
                  symbols: ['ANN', 'BOB'],
                },
                name: 'name',
                default: 'ANN',
              },
            ],
          },
        ],
      });
    });

    test('custom import hook', async () => {
      let opts = {
        importHook: createImportHook({'foo.avdl': 'protocol Foo {}'}),
      };
      const schema = await assembleProtocol('foo.avdl', opts);
      assert.deepEqual(schema, {protocol: 'Foo'});
    });

    test('empty file', async () => {
      let opts = {
        importHook: createImportHook({'foo.avdl': ''}),
      };
      await assert.rejects(assembleProtocol('foo.avdl', opts), /eof/);
    });

    test('duplicate message', async () => {
      let hook = createImportHook({
        '1.avdl': 'protocol First { double one(); int one(); }',
      });
      await assert.rejects(
        assembleProtocol('1.avdl', {importHook: hook}),
        /duplicate message/
      );
    });

    test('import idl', async () => {
      let opts = {
        importHook: createImportHook({
          '1.avdl': 'import idl "2.avdl"; protocol First {}',
          '2.avdl': 'protocol Second { fixed One(1); int one(); }',
        }),
      };
      const schema = await assembleProtocol('1.avdl', opts);
      assert.deepEqual(schema, {
        protocol: 'First',
        messages: {one: {request: [], response: 'int'}},
        types: [{name: 'One', type: 'fixed', size: 1}],
      });
    });

    test('import idl from namespaced protocol name', async () => {
      let opts = {
        importHook: createImportHook({
          '1.avdl': 'import idl "2.avdl"; protocol first.First {}',
          '2.avdl': 'protocol Second { fixed One(1); }',
        }),
      };
      const schema = await assembleProtocol('1.avdl', opts);
      assert.deepEqual(schema, {
        protocol: 'first.First',
        types: [{name: 'One', type: 'fixed', size: 1, namespace: ''}],
      });
    });

    test('import idl inside protocol', async () => {
      let opts = {
        importHook: createImportHook({
          '1.avdl': 'protocol First {int two(); import idl "2.avdl";}',
          '2.avdl': 'protocol Second { fixed Foo(1); }',
        }),
      };
      const schema = await assembleProtocol('1.avdl', opts);
      assert.deepEqual(schema, {
        protocol: 'First',
        messages: {two: {request: [], response: 'int'}},
        types: [{name: 'Foo', type: 'fixed', size: 1}],
      });
    });

    test('import idl strip redundant namespaces', async () => {
      let opts = {
        importHook: createImportHook({
          '1.avdl':
            'protocol test.First { import idl "2.avdl"; fixed One(1); }',
          '2.avdl':
            'protocol other.Second { import idl "3.avdl"; fixed Two(2); }',
          '3.avdl': 'protocol test.Third { fixed Three(3); }',
        }),
      };
      const schema = await assembleProtocol('1.avdl', opts);
      assert.deepEqual(schema, {
        protocol: 'test.First',
        types: [
          {name: 'Three', type: 'fixed', size: 3},
          {name: 'Two', type: 'fixed', size: 2, namespace: 'other'},
          {name: 'One', type: 'fixed', size: 1},
        ],
      });
    });

    test('import idl from nested paths', async () => {
      let opts = {
        importHook: createImportHook({
          'a/1.avdl': 'import idl "2.avdl"; protocol A1 { fixed One(1); }',
          'a/2.avdl': 'import idl "../b/3.avdl"; protocol A2 { fixed Two(2); }',
          'b/3.avdl': 'protocol B3 { fixed Three(3); }',
        }),
      };
      const schema = await assembleProtocol('a/1.avdl', opts);
      assert.deepEqual(schema, {
        protocol: 'A1',
        types: [
          {name: 'Three', type: 'fixed', size: 3},
          {name: 'Two', type: 'fixed', size: 2},
          {name: 'One', type: 'fixed', size: 1},
        ],
      });
    });

    test('message names inherited from Object.prototype', async () => {
      const importHook = createImportHook({
        A: 'import idl "B"; import protocol "C"; protocol A { int toString(); }',
        B: 'protocol B { string constructor(); }',
        C: '{"protocol":"C","messages":{"__proto__":{"request":[],"response":"long"}}}',
      });
      const {messages} = await assembleProtocol('A', {importHook});
      assert.strictEqual(Object.getPrototypeOf(messages), Object.prototype);
      assert.deepStrictEqual(JSON.parse(JSON.stringify(messages)), {
        toString: {request: [], response: 'int'},
        constructor: {request: [], response: 'string'},
        ['__proto__']: {request: [], response: 'long'},
      });
    });

    test('duplicate message from import', async () => {
      let hook = createImportHook({
        '1.avdl': 'import idl "2.avdl";\nprotocol First { double one(); }',
        '2.avdl': 'protocol Second { int one(); }',
      });
      await assert.rejects(
        assembleProtocol('1.avdl', {importHook: hook}),
        /duplicate message/
      );
    });

    test('repeated import', async () => {
      let opts = {
        importHook: createImportHook({
          '1.avdl': 'import idl "2.avdl";import idl "3.avdl";protocol A {}',
          '2.avdl': 'import idl "3.avdl";protocol B { enum Number { ONE } }',
          '3.avdl': 'protocol C { enum Letter { A } }',
        }),
      };
      const schema = await assembleProtocol('1.avdl', opts);
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [
          {name: 'Letter', type: 'enum', symbols: ['A']},
          {name: 'Number', type: 'enum', symbols: ['ONE']},
        ],
      });
    });

    test('import protocol', async () => {
      let opts = {
        importHook: createImportHook({
          1: 'import protocol "2";import protocol "3.avpr"; protocol A {}',
          2: JSON.stringify({
            protocol: 'B',
            types: [{name: 'Letter', type: 'enum', symbols: ['A']}],
            messages: {ping: {request: [], response: 'boolean'}},
          }),
          '3.avpr': '{"protocol": "C"}',
        }),
      };
      const schema = await assembleProtocol('1', opts);
      assert.deepEqual(schema, {
        protocol: 'A',
        messages: {ping: {request: [], response: 'boolean'}},
        types: [{name: 'Letter', type: 'enum', symbols: ['A']}],
      });
    });

    test('import protocol with namespace', async () => {
      let hook = createImportHook({
        A: 'import protocol "B";import protocol "C";protocol A {}',
        B: JSON.stringify({
          protocol: 'bb.B',
          namespace: 'b', // Takes precedence.
          types: [{name: 'Letter', type: 'enum', symbols: ['A']}],
        }),
        C: JSON.stringify({
          protocol: 'C',
          namespace: 'c',
          types: [{name: 'Letter', type: 'enum', symbols: ['A']}],
        }),
      });
      const schema = await assembleProtocol('A', {importHook: hook});
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [
          {namespace: 'b', name: 'Letter', type: 'enum', symbols: ['A']},
          {namespace: 'c', name: 'Letter', type: 'enum', symbols: ['A']},
        ],
      });
    });

    test('import protocol with namespaced name', async () => {
      let hook = createImportHook({
        A: 'import protocol "B";protocol A {}',
        B: JSON.stringify({
          protocol: 'b.B',
          types: [{name: 'Letter', type: 'enum', symbols: ['A']}],
        }),
      });
      const schema = await assembleProtocol('A', {importHook: hook});
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [{namespace: 'b', name: 'Letter', type: 'enum', symbols: ['A']}],
      });
    });

    test('import protocol with duplicate message', async () => {
      let hook = createImportHook({
        A: 'import protocol "B";import protocol "C";protocol A {}',
        B: JSON.stringify({
          protocol: 'B',
          messages: {ping: {request: [], response: 'boolean'}},
        }),
        C: JSON.stringify({
          protocol: 'C',
          messages: {ping: {request: [], response: 'boolean'}},
        }),
      });
      await assert.rejects(
        assembleProtocol('A', {importHook: hook}),
        /duplicate message/
      );
    });

    test('import schema', async () => {
      let hook = createImportHook({
        1: 'import schema "2"; protocol A {}',
        2: JSON.stringify({name: 'Number', type: 'enum', symbols: ['1']}),
      });
      const schema = await assembleProtocol('1', {importHook: hook});
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [{name: 'Number', type: 'enum', symbols: ['1']}],
      });
    });

    test('import hook error', async () => {
      let hook = function ({path: fpath}, cb) {
        if (path.basename(fpath) === 'A.avdl') {
          cb(null, {
            contents: 'import schema "hi"; protocol A {}',
            path: fpath,
          });
        } else {
          cb(new Error('foo'));
        }
      };
      await assert.rejects(
        assembleProtocol('A.avdl', {importHook: hook}),
        /foo/
      );
    });

    test('import hook idl error', async () => {
      let hook = function ({path: fpath}, cb) {
        if (path.basename(fpath) === 'A.avdl') {
          cb(null, {
            contents: 'import idl "hi"; protocol A {}',
            path: fpath,
          });
        } else {
          cb(new Error('bar'));
        }
      };
      await assert.rejects(
        assembleProtocol('A.avdl', {importHook: hook}),
        /bar/
      );
    });

    test('import invalid kind', async () => {
      let hook = createImportHook({'A.avdl': 'import foo "2";protocol A {}'});
      await assert.rejects(
        assembleProtocol('A.avdl', {importHook: hook}),
        /invalid import/
      );
    });

    test('import invalid JSON', async () => {
      let hook = createImportHook({
        1: 'import schema "2"; protocol A {}',
        2: '{',
      });
      await assert.rejects(assembleProtocol('1', {importHook: hook}), {
        path: '2',
      });
    });

    test('annotated union', async () => {
      let hook = createImportHook({
        1: 'protocol A { /** 1 */ @bar(true) union { null, int } foo(); }',
      });
      await assert.rejects(
        assembleProtocol('1', {importHook: hook}),
        /union annotations/
      );
    });

    test('commented import', async () => {
      let hook = createImportHook({
        1: '/* import idl "2"; */ // import idl "3"\nprotocol A {}',
        2: 'foo', // Invalid IDL.
        3: 'bar', // Same.
      });
      await assembleProtocol('1', {importHook: hook});
    });

    test('qualified name', async () => {
      let hook = createImportHook({
        1: 'protocol A { fixed one.One(1); }',
      });
      const schema = await assembleProtocol('1', {importHook: hook});
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [{name: 'one.One', type: 'fixed', size: 1}],
      });
    });

    test('inline fixed', async () => {
      let hook = createImportHook({
        1: 'protocol A { record Two { fixed One(1) one; } }',
      });
      const schema = await assembleProtocol('1', {importHook: hook});
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [
          {
            name: 'Two',
            type: 'record',
            fields: [
              {name: 'one', type: {name: 'One', type: 'fixed', size: 1}},
            ],
          },
        ],
      });
    });

    test('one way void', async () => {
      let hook = createImportHook({
        1: 'protocol A { void ping(); @foo(true) void pong(); }',
      });
      let opts = {importHook: hook, oneWayVoid: true};
      const schema = await assembleProtocol('1', opts);
      assert.deepEqual(schema, {
        protocol: 'A',
        messages: {
          ping: {response: 'null', request: [], 'one-way': true},
          pong: {
            response: {foo: true, type: 'null'},
            request: [],
            'one-way': true,
          },
        },
      });
    });

    test('javadoc precedence', async () => {
      let hook = createImportHook({
        1: 'protocol A {/**1*/ @doc(2) fixed One(1);}',
      });
      let opts = {importHook: hook, reassignJavadoc: true};
      const schema = await assembleProtocol('1', opts);
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [{name: 'One', type: 'fixed', size: 1, doc: 2}],
      });
    });

    test('reset namespace', async () => {
      let hook = createImportHook({
        1: 'protocol A { import idl "2"; }',
        2: '@namespace("b") protocol B { @namespace("") fixed One(1); }',
      });
      const schema = await assembleProtocol('1', {importHook: hook});
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [{name: 'One', type: 'fixed', size: 1}],
      });
    });

    test('reset nested namespace', async () => {
      let hook = createImportHook({
        1: 'protocol A { import idl "2"; }',
        2: 'import idl "3"; @namespace("b") protocol B {}',
        3: 'protocol C { fixed Two(1); }',
      });
      const schema = await assembleProtocol('1', {importHook: hook});
      assert.deepEqual(schema, {
        protocol: 'A',
        types: [{name: 'Two', type: 'fixed', size: 1}],
      });
    });

    // Import hook from strings.
    function createImportHook(imports) {
      return function ({path: fpath, importerPath}, cb) {
        let key = path.normalize(path.join(path.dirname(importerPath), fpath));
        let str = imports[key];
        delete imports[key];
        process.nextTick(() => {
          cb(
            null,
            typeof str === 'string'
              ? {
                  contents: str,
                  path: key,
                }
              : undefined
          );
        });
      };
    }
  });

  suite('readSchema', () => {
    let readSchema = specs.readSchema;

    test('unterminated annotation', () => {
      assert.throws(() => readSchema('@foo'), /unterminated annotation/);
    });

    test('anonymous record', () => {
      assert.deepEqual(readSchema('/** A foo. */ record { int foo; }'), {
        doc: 'A foo.',
        type: 'record',
        fields: [{type: 'int', name: 'foo'}],
      });
    });

    test('fixed', () => {
      assert.deepEqual(
        readSchema('@logicalType("address") @live(true) fixed Address(6)'),
        {
          type: 'fixed',
          size: 6,
          live: true,
          name: 'Address',
          logicalType: 'address',
        }
      );
    });

    test('no implicit collection tags', () => {
      assert.throws(() => {
        readSchema('record { array int bars; }', {delimitedCollections: true});
      }, /</);
    });

    test('mismatched implicit collection tags', () => {
      assert.throws(() => {
        readSchema('array < int');
      }, />/);
    });

    test('implicit collection tags', () => {
      assert.deepEqual(readSchema('record { array int bars; }'), {
        type: 'record',
        fields: [{type: {type: 'array', items: 'int'}, name: 'bars'}],
      });
    });

    test('mismatched implicit collection tags', () => {
      assert.throws(() => {
        readSchema('record { array < int bars; }');
      }, />/);
    });

    test('default type ref', () => {
      assert.deepEqual(readSchema('@precision(4) @scale(2) decimal'), {
        type: 'bytes',
        logicalType: 'decimal',
        precision: 4,
        scale: 2,
      });
    });

    test('type references only match own properties', () => {
      for (const name of ['constructor', 'toString', '__proto__']) {
        assert.strictEqual(readSchema(name), name);
      }
      const typeRefs = {constructor: {type: 'long'}};
      assert.strictEqual(readSchema('constructor', {typeRefs}), 'long');
      assert.strictEqual(readSchema('toString', {typeRefs}), 'toString');
    });

    test('custom type ref', () => {
      let typeRefs = {foo: {logicalType: 'foo', type: 'long'}};
      assert.deepEqual(readSchema('record { foo bar; }', {typeRefs}), {
        type: 'record',
        fields: [
          {
            name: 'bar',
            type: {type: 'long', logicalType: 'foo'},
          },
        ],
      });
    });

    test('type ref overwrite attributes', () => {
      let typeRefs = {ip: {logicalType: 'ip', type: 'fixed', size: 4}};
      assert.deepEqual(
        readSchema('record { @size(16) ip ipV6; }', {typeRefs}),
        {
          type: 'record',
          fields: [
            {
              name: 'ipV6',
              type: {type: 'fixed', size: 16, logicalType: 'ip'},
            },
          ],
        }
      );
    });

    test('optional field no default value', () => {
      const usingQuestionMark = readSchema('record { int? optionalInt; }');
      const usingUnion = readSchema('record { union{null,int} optionalInt; }');
      assert.deepEqual(usingQuestionMark, usingUnion);
    });

    test('optional field null default value', () => {
      const usingQuestionMark = readSchema(
        'record { int? optionalInt = null; }'
      );
      const usingUnion = readSchema(
        'record { union{null,int} optionalInt = null; }'
      );
      assert.deepEqual(usingQuestionMark, usingUnion);
    });

    test('optional field non-null default value', () => {
      const usingQuestionMark = readSchema('record { int? optionalInt = 0; }');
      const usingUnion = readSchema(
        'record { union{int,null} optionalInt = 0; }'
      );
      assert.deepEqual(usingQuestionMark, usingUnion);
    });

    test('optional field with annotations', () => {
      const usingQuestionMark = readSchema(
        'record { int? @order("ascending") optionalInt = 0; }'
      );
      const usingUnion = readSchema(
        'record { union{int,null} @order("ascending") optionalInt = 0; }'
      );
      assert.deepEqual(usingQuestionMark, usingUnion);
    });
  });

  suite('readProtocol', () => {
    let readProtocol = specs.readProtocol;

    test('anonymous protocol with javadoced type', () => {
      assert.deepEqual(readProtocol('protocol { /** Foo. */ int; }'), {
        types: [{doc: 'Foo.', type: 'int'}],
      });
    });

    test('invalid message suffix', () => {
      assert.throws(() => {
        readProtocol('protocol { void foo() repeated; }');
      }, /suffix/);
    });

    test('imports', () => {
      assert.throws(() => {
        readProtocol('protocol { import idl "Foo.avdl"; }');
      }, /unresolvable/);
    });
  });

  suite('read', () => {
    let read = specs.read;

    test('inline protocol', () => {
      assert.deepEqual(read('protocol { /** Foo. */ int; }'), {
        types: [{doc: 'Foo.', type: 'int'}],
      });
    });

    test('protocol path', () => {
      assert.deepEqual(read(path.join(DPATH, 'Ping.avdl')), {
        protocol: 'Ping',
        messages: {ping: {request: [], response: 'id.Id'}},
        types: [{type: 'fixed', name: 'Id', size: 64, namespace: 'id'}],
      });
    });

    test('path to type schema', () => {
      assert.deepEqual(read(path.join(DPATH, 'Id.avsc')), {
        type: 'fixed',
        name: 'Id',
        size: 64,
        namespace: 'id',
      });
    });

    test('path to type IDL', () => {
      assert.deepEqual(read(path.join(DPATH, 'Id.avdl')), {
        type: 'fixed',
        name: 'Id',
        size: 64,
        namespace: 'id',
      });
    });

    test('invalid string', () => {
      let str = 'protocol { void foo() repeated; }';
      assert.equal(read(str), str);
    });
  });

  suite('Tokenizer', () => {
    let Tokenizer = specs.Tokenizer;

    test('next', () => {
      assert.deepEqual(getTokens('hello; "you"'), [
        {id: 'name', pos: 0, val: 'hello'},
        {id: 'operator', pos: 5, val: ';'},
        {id: 'string', pos: 6, val: '"you"'},
      ]);
    });

    test('next silent', () => {
      let t = new Tokenizer('fee 1');
      assert.equal(t.next().val, 'fee');
      assert.strictEqual(t.next({val: '2', silent: true}), undefined);
      assert.equal(t.next().val, '1');
    });

    test('invalid comment', () => {
      assert.throws(() => {
        getToken('/** rew');
      });
    });

    test('invalid string', () => {
      assert.throws(() => {
        getToken('"rewr\\"re');
      }, /unterminated/);
    });

    test('JSON token boundaries', () => {
      for (const [input, expected] of [
        ['{}a', 2],
        ['123', 3],
        ['[1,2]', 5],
        ['true', 4],
        ['null', 4],
        ['falseish', 5],
        ['"false"', 7],
      ]) {
        const tokenizer = new Tokenizer(input);
        tokenizer.next({id: 'json'});
        assert.equal(tokenizer.pos, expected);
      }
      assert.throws(() => getToken('', 'json'));
      assert.throws(() => getToken('  {a', 'json'), {colNum: 2});
    });

    test('valid JSON', () => {
      [
        {str: '324,', val: 324},
        {str: '3,', val: 3},
        {str: '-54,', val: -54},
        {str: '-5.4)', val: -5.4},
        {str: '"324",', val: '324'},
        {str: '"hello \\"you\\""r', val: 'hello "you"'},
        {str: '{}o', val: {}},
        {str: '{"a": 1},', val: {a: 1}},
        {str: '[]', val: []},
        {str: 'true+1', val: true},
        {str: 'null.1', val: null},
        {str: 'false::', val: false},
        {str: '["[", {"}": null}, true]', val: ['[', {'}': null}, true]},
      ].forEach((el) => {
        assert.deepEqual(getToken(el.str, 'json').val, el.val);
      });
    });

    test('invalid JSON', () => {
      assert.throws(() => {
        getToken('{"rew": "3}"', 'json');
      });
      assert.throws(() => {
        getToken('{"rew": "3}"]', 'json');
      });
    });

    test('name', () => {
      [
        {str: 'hi', val: 'hi'},
        {str: '`i3i`', val: 'i3i'},
      ].forEach((el) => {
        assert.deepEqual(getToken(el.str).val, el.val);
      });
    });

    test('non-matching', () => {
      assert.throws(() => {
        getToken('\n1', 'name');
      });
      assert.throws(() => {
        getToken('{', undefined, '}');
      });
    });

    function getToken(str, id, val) {
      let tokenizer = new Tokenizer(str);
      return tokenizer.next({id, val});
    }

    function getTokens(str) {
      let tokenizer = new Tokenizer(str);
      let tokens = [];
      let token;
      while ((token = tokenizer.next()).id !== '(eof)') {
        tokens.push(token);
      }
      return tokens;
    }
  });
});
