'use strict';

// Codecs may complete out of order. Only release consecutive blocks.
module.exports = class OrderedQueue {
  _index = 0;
  _items = new Map();

  push(item) {
    this._items.set(item.index, item);
  }

  pop() {
    const item = this._items.get(this._index);
    if (!item) {
      return null;
    }
    this._items.delete(this._index++);
    return item;
  }
};
