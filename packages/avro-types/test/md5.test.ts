import {getHash} from '../src/md5.js';
import {getHash as nodeHash} from '../src/platform.js';

suite('portable hashing', () => {
  test('matches Node MD5 across padding and block boundaries', () => {
    for (const length of [0, 55, 56, 63, 64, 65, 128]) {
      const data = 'a'.repeat(length);
      expect(getHash(data)).toEqual(nodeHash(data, 'md5'));
    }
  });

  test('rejects unsupported algorithms', () => {
    expect(() => getHash('abc', 'sha256')).toThrow('only md5 is supported');
  });
});
