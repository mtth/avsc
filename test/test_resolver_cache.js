/* jshint node: true, mocha: true */
'use strict';

var assert = require('assert');
var Type = require('../lib/types').Type;

suite('resolver cache rollback', function () {
  function pair(evolve, aliases) {
    var a = {type: 'record', name: 'A', fields: [{name: 'value', type: 'string'}]};
    var b = {type: 'record', name: 'B', fields: [{name: 'value', type: 'int'}]};
    if (evolve) b.fields.push({name: 'note', type: 'string', 'default': 'old'});
    if (aliases) {
      a.name = 'NewA'; a.aliases = ['A'];
      b.name = 'NewB'; b.aliases = ['B'];
    }
    return {type: 'record', name: 'Pair', fields: [
      {name: 'first', type: [a, b]},
      {name: 'second', type: [a.name, b.name]}
    ]};
  }

  [false, true].forEach(function (evolve) {
    test('repeated union, default added: ' + evolve, function () {
      var writer = Type.forSchema(pair(false));
      var reader = Type.forSchema(pair(evolve));
      var value = {first: {B: {value: 1}}, second: {B: {value: 2}}};
      var result = reader.fromBuffer(writer.toBuffer(value), reader.createResolver(writer));
      assert.deepEqual(result, {
        first: {B: evolve ? {value: 1, note: 'old'} : {value: 1}},
        second: {B: evolve ? {value: 2, note: 'old'} : {value: 2}}
      });
    });
  });

  test('repeated union with reader aliases', function () {
    var writer = Type.forSchema(pair(false));
    var reader = Type.forSchema(pair(true, true));
    var value = {first: {B: {value: 1}}, second: {B: {value: 2}}};
    assert.deepEqual(reader.fromBuffer(writer.toBuffer(value), reader.createResolver(writer)), {
      first: {NewB: {value: 1, note: 'old'}}, second: {NewB: {value: 2, note: 'old'}}
    });
  });

  test('failed record removes completed children depending on its placeholder', function () {
    var writer = Type.forSchema({type: 'record', name: 'Parent', fields: [
      {name: 'child', type: {type: 'record', name: 'Child', fields: [
        {name: 'parent', type: ['null', 'Parent']}
      ]}},
      {name: 'bad', type: 'string'}
    ]});
    var reader = Type.forSchema({type: 'record', name: 'Parent', fields: [
      {name: 'child', type: {type: 'record', name: 'Child', fields: [
        {name: 'parent', type: ['null', 'Parent']}
      ]}},
      {name: 'bad', type: 'int'}
    ]});
    var sentinel = {};
    var registry = {existing: sentinel};
    assert.throws(function () { reader.createResolver(writer, {registry: registry}); });
    assert.deepEqual(Object.keys(registry), ['existing']);
    assert.strictEqual(registry.existing, sentinel);
    // Retrying must reject incompatibility rather than return a stale resolver.
    assert.throws(function () { reader.createResolver(writer, {registry: registry}); });
  });

  test('mutually recursive union records retain valid placeholders', function () {
    function tree(evolve) {
      return {type: 'record', name: 'Tree', fields: [{name: 'entries', type: {type: 'map', values: [
        {type: 'record', name: 'Text', fields: [{name: 'value', type: 'string'}].concat(
          evolve ? [{name: 'note', type: 'string', 'default': ''}] : []
        )},
        {type: 'record', name: 'List', fields: [{name: 'items', type: {type: 'array', items: 'Tree'}}]},
        'Tree'
      ]}}]};
    }
    var writer = Type.forSchema(tree(false));
    var reader = Type.forSchema(tree(true));
    var value = {entries: {list: {List: {items: [{entries: {
      frame: {Tree: {entries: {leaf: {Text: {value: 'hello'}}}}}
    }}]}}}};
    var expected = JSON.parse(JSON.stringify(value));
    expected.entries.list.List.items[0].entries.frame.Tree.entries.leaf.Text.note = '';
    assert.deepEqual(reader.fromBuffer(writer.toBuffer(value), reader.createResolver(writer)), expected);
  });
});
