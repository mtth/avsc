// Codecs may complete out of order. Only release consecutive blocks.
export class OrderedQueue<T extends {index: number}> {
  private _index = 0;
  private readonly _items = new Map<number, T>();

  push(item: T): void {
    this._items.set(item.index, item);
  }

  pop(): T | null {
    const item = this._items.get(this._index);
    if (!item) {
      return null;
    }
    this._items.delete(this._index++);
    return item;
  }
}
