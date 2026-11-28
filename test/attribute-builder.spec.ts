import { DynamoDB } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocument } from '@aws-sdk/lib-dynamodb';
import { AttributeBuilder } from '../src/attribute-builder';
import { Wrapper } from '../src/comparison';
import { DynamoUpdater } from '../src/dynamo-updater';
import { KeyOperation } from '../src/operation';
import { DynamoQuerier, TableClient } from '../src';
import { indexTableDefinition } from './tables';

const dynamo = new DynamoDB({
  endpoint: { hostname: 'localhost', port: 5001, protocol: 'http:', path: '/' },
  region: 'local-env',
  credentials: { accessKeyId: 'x', secretAccessKey: 'x' },
});
const table = new TableClient(indexTableDefinition, {
  tableName: 'indexTableDefinition',
  client: DynamoDBDocument.from(dynamo),
});

function valuesOf(builder: AttributeBuilder): unknown[] {
  return Object.values(builder.asInput().ExpressionAttributeValues ?? {});
}

describe('Expression attribute values', () => {
  // Names must not depend on random numbers being different
  beforeEach(() => {
    jest.spyOn(Math, 'random').mockReturnValue(0.5);
  });
  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('should keep every value added to a builder', () => {
    const builder = AttributeBuilder.create();
    const names = Array.from({ length: 1000 }, (_, i) => builder.addValue(i));
    expect(new Set(names).size).toEqual(1000);
    const values = builder.asInput().ExpressionAttributeValues as any;
    names.forEach((name, i) => expect(values[name]).toEqual(i));
  });

  it('should keep the values of both builders when combined', () => {
    const a = AttributeBuilder.create();
    const b = AttributeBuilder.create();
    const aName = a.addValue('a');
    const bName = b.addValue('b');
    a.combine(b);
    const afterName = a.addValue('after');
    expect(new Set([aName, bName, afterName]).size).toEqual(3);
    expect(a.asInput().ExpressionAttributeValues).toEqual({
      [aName]: 'a',
      [bName]: 'b',
      [afterName]: 'after',
    });
  });

  it('should allow a builder to be combined with itself', () => {
    const builder = AttributeBuilder.create();
    builder.addValue(NaN);
    builder.combine(builder);
    expect(valuesOf(builder)).toEqual([NaN]);
  });

  it('should keep the values of both comparisons when joined', () => {
    const a = new KeyOperation<string>(
      'first',
      new Wrapper(AttributeBuilder.create()),
    ).eq('a');
    const b = new KeyOperation<string>(
      'second',
      new Wrapper(AttributeBuilder.create()),
    ).between('b', 'c');
    expect(valuesOf(a.and(b).attributeBuilder)).toEqual(['a', 'b', 'c']);
  });

  it('should keep condition, update and increment values', () => {
    const builder = AttributeBuilder.create();
    builder.addValue('condition');
    DynamoUpdater.updateExpression(builder, { text: 'update', count: 2 }, [
      { key: 'count', start: 0 },
    ]);
    expect(valuesOf(builder)).toEqual(['condition', 'update', 0, 2]);
  });

  it('should query the given partition when there is a filter', async () => {
    const hash = 'attribute-builder-test';
    const item = { hash, sort: 'a', indexHash: 'index' };
    await table.put(item);
    const result = await table.query(
      { hash, sort: (sort) => sort.between('a', 'b') },
      { filter: (compare) => compare().indexHash.eq('index') },
    );
    expect(result.member).toEqual([item]);
  });

  it('should include provided names and values in the input', () => {
    const builder = AttributeBuilder.create();
    const name = builder.addValue('generated');
    expect(
      builder.asInput({
        expressionAttributeNames: { '#text': 'text' },
        expressionAttributeValues: { ':text': { S: 'provided' } },
      }),
    ).toEqual({
      ExpressionAttributeNames: { '#text': 'text' },
      ExpressionAttributeValues: {
        ':text': { S: 'provided' },
        [name]: 'generated',
      },
    });
  });

  it('should reject a provided value that uses a generated name', () => {
    const builder = AttributeBuilder.create();
    const name = builder.addValue('generated');
    expect(() =>
      builder.asInput({
        expressionAttributeValues: { [name]: { S: 'provided' } },
      }),
    ).toThrow(`Expression attribute value ${name} is already in use`);
  });

  it('should query with provided values', async () => {
    const hash = 'attribute-builder-provided-test';
    const item = { hash, sort: 'a', indexHash: 'index' };
    await table.put(item);
    await table.put({ ...item, sort: 'b', indexHash: 'other' });
    const executor = new DynamoQuerier(indexTableDefinition, {
      tableName: 'indexTableDefinition',
      client: DynamoDBDocument.from(dynamo),
    }).queryExecutor(
      { hash },
      {
        expressionAttributeNames: { '#index': 'indexHash' },
        expressionAttributeValues: { ':index': 'index' },
      },
    );
    executor.input.FilterExpression = '#index = :index';
    expect((await executor.execute()).member).toEqual([item]);
  });
});
