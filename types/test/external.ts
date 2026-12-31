import {
  isType,
  LogicalType,
  parseType,
  type SchemaInput,
  type Type,
} from '@avro/types';

type Infer<S> = S extends 'string'
  ? string
  : S extends 'int'
    ? number
    : S extends {readonly type: 'array'; readonly items: infer E}
      ? Infer<E>[]
      : unknown;

function compile<const S extends SchemaInput>(schema: S): Type<Infer<S>> {
  return parseType<Infer<S>>(schema);
}
const strings = compile({type: 'array', items: 'string'});
strings.binaryDecode(strings.binaryEncode(['abc'])).map((s) => s.toUpperCase());
// @ts-expect-error External inference rejects a number.
strings.binaryEncode([1]);

interface Pet {
  name: string;
  age: number;
}
interface Input {
  name: string;
  age?: number;
}
const schema = {
  type: 'record',
  name: 'Pet',
  fields: [
    {name: 'name', type: 'string'},
    {name: 'age', type: 'int', default: 0},
  ],
} as const;
const pet: Type<Pet, Input> = parseType<Pet, Input>(schema);
const bytes = pet.binaryEncode({name: 'Ada'});
pet.binaryDecode(bytes).age.toFixed();
pet.jsonDecode({}, pet.createResolver(pet)).age.toFixed();
// @ts-expect-error The input still requires a name.
pet.binaryEncode({});
const candidate: unknown = {};
pet.checkValid(candidate);
candidate.name.toUpperCase();
// @ts-expect-error Validation does not populate defaults.
candidate.age.toFixed();
parseType({type: 'array', items: pet});
if (isType(pet, 'record')) {
  pet.fields.map((f) => f.name);
}
class Timestamp extends LogicalType<Date, Date, number> {
  protected _toValue(value: Date): number {
    return value.getTime();
  }
  protected _fromValue(value: number): Date {
    return new Date(value);
  }
}
parseType<Date>(
  {type: 'long', logicalType: 'time'},
  {logicalTypes: {time: Timestamp}}
);
